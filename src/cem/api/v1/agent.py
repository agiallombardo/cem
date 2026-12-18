from __future__ import annotations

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
        s503="The database is unavailable (database_unavailable), or the agent's settings are "
        "missing (agent_not_configured; the message names the variables, never values)",
    ),
)
async def ask(body: AskRequest, request: Request) -> AskResponse:
    """The agent calls the CEM API (records) and Cube (totals) with its own read credentials and
    answers from what they return. It cannot write anything. The answer is plain text plus A2UI
    messages for the results it used."""
    settings = get_settings(request)
    try:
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
