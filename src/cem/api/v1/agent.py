from __future__ import annotations

import asyncio
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Request
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, StringConstraints

from cem.agent import service
from cem.agent.loop import AgentLoopError
from cem.api.auth import read_caller
from cem.api.deps import get_settings
from cem.api.errors import ApiError
from cem.api.middleware import request_log
from cem.llm.openrouter import OpenRouterError
from cem.schemas.common import AUTHED, errors
from cem.schemas.types import no_control_chars

router = APIRouter(dependencies=[Depends(read_caller)])

# Asks running at once in this process (CEM_AGENT_MAX_CONCURRENCY): an ask holds a worker and upstream
# connections for up to CEM_AGENT_TIMEOUT_S, so a surplus is refused at once, never queued.
_slots: asyncio.Semaphore | None = None
_slots_size = 0


def _semaphore(size: int) -> asyncio.Semaphore:
    global _slots, _slots_size
    if _slots is None or _slots_size != size:
        _slots, _slots_size = asyncio.Semaphore(size), size
    return _slots


class AskRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=1, max_length=1000),
        AfterValidator(no_control_chars),
    ] = Field(description="A question in plain words. Asked of the agent as written.")


class AskResponse(BaseModel):
    text: str = Field(description="A short plain-text answer.")
    messages: list[dict[str, Any]] = Field(
        description="A2UI messages (createSurface, updateComponents, updateDataModel) for the "
        "results the answer rests on; empty when there is nothing to draw."
    )


@router.post(
    "/ask",
    summary="Ask the read-only agent a question",
    openapi_extra={
        "x-idempotent": "Reads only: nothing is written, so repeating the call changes no data "
        "(the model may word the answer differently)."
    },
    responses=errors(
        *AUTHED,
        422,
        502,
        s502="The language model did not answer, or the ask passed its overall deadline "
        "(CEM_AGENT_TIMEOUT_S): agent_upstream_error",
        s503="The database is unavailable (database_unavailable), the agent's settings are "
        "missing (agent_not_configured; the message names the variables, never values), or "
        "CEM_AGENT_MAX_CONCURRENCY asks are already running (agent_busy; try again shortly)",
    ),
)
async def ask(body: AskRequest, request: Request) -> AskResponse:
    """The agent calls the CEM API (records) and Cube (totals) with its own read credentials and
    answers from what they return. It cannot write anything. The answer is plain text plus A2UI
    messages for the results it used."""
    settings = get_settings(request)
    slots = _semaphore(settings.agent_max_concurrency)
    if slots.locked():
        raise ApiError(
            503, "agent_busy", "the agent is answering other questions; try again shortly"
        )
    try:
        async with slots:  # free, so taken without waiting; released on any exit
            result = await service.ask(settings, body.question)
    except service.AgentNotConfiguredError as exc:
        raise ApiError(
            503,
            "agent_not_configured",
            "the agent is not configured; missing: " + ", ".join(exc.missing),
        ) from None
    except (OpenRouterError, AgentLoopError) as exc:
        request_log(request)["agent_error"] = type(exc).__name__
        raise ApiError(502, "agent_upstream_error", "the language model did not answer") from None
    return AskResponse(**result)
