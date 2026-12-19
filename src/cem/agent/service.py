"""One question in, ``{"text", "messages"}`` out. Shared by ``POST /api/v1/agent/ask`` and ``cem agent ask``."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

import httpx

from cem.agent import a2ui, loop
from cem.agent.cube import CubeClient
from cem.agent.records import RecordsClient
from cem.agent.tools import Toolbox
from cem.config import Settings
from cem.llm.openrouter import OpenRouterClient


class AgentNotConfiguredError(Exception):
    """A setting the agent needs is missing. ``missing`` holds the variable names (never values)."""

    def __init__(self, missing: list[str]) -> None:
        super().__init__("agent settings missing: " + ", ".join(missing))
        self.missing = missing


def missing_settings(settings: Settings) -> list[str]:
    def blank(value: str | None) -> bool:
        return not (value or "").strip()

    def blank_secret(value: Any) -> bool:
        return value is None or blank(value.get_secret_value())

    checks = [
        ("CEM_OPENROUTER_API_KEY", blank_secret(settings.openrouter_api_key)),
        ("CEM_OPENROUTER_CHAT_MODEL", blank(settings.openrouter_chat_model)),
        ("CEM_AGENT_API_URL", blank(settings.agent_api_url)),
        ("CEM_AGENT_API_KEY", blank_secret(settings.agent_api_key)),
        ("CEM_CUBE_API_URL", blank(settings.cube_api_url)),
        ("CEM_CUBE_API_SECRET", blank_secret(settings.cube_api_secret)),
    ]
    return [name for name, is_missing in checks if is_missing]


async def ask(
    settings: Settings,
    question: str,
    *,
    model: loop.ChatModel | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Raises ``AgentNotConfiguredError`` before any call is made, and the OpenRouter errors when the
    model cannot be reached (a failing tool is reported to the model, not raised); ``AgentTimeoutError``
    when the whole ask passes ``CEM_AGENT_TIMEOUT_S`` (the work is cancelled). ``transport``
    replaces the network for the CEM API and Cube clients (tests)."""
    missing = missing_settings(settings)
    if missing:
        raise AgentNotConfiguredError(missing)
    toolbox = Toolbox(
        RecordsClient(settings, transport=transport), CubeClient(settings, transport=transport)
    )
    try:
        async with asyncio.timeout(settings.agent_timeout_s):
            answer = await loop.run(
                model or OpenRouterClient(settings),
                toolbox,
                question,
                now=now,
                max_tokens=settings.agent_max_tokens,
                max_tool_calls=settings.agent_max_tool_calls,
            )
    except TimeoutError:
        raise loop.AgentTimeoutError("the ask passed its overall deadline") from None
    return {
        "text": answer.text,
        "messages": a2ui.build_messages(answer.shown, now=now or datetime.now(UTC)),
    }
