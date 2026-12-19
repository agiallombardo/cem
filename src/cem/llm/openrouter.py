"""OpenRouter chat completions and embeddings over httpx. No route, worker or job calls it.

Nothing is logged here, and no error holds the API key, a prompt, an input or a response: the
messages are fixed texts, and an error is raised outside the ``except`` block that saw the cause,
so the cause (an httpx error holds the request and its headers, a JSON error the body) is not
chained to it.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import httpx

from cem.config import Settings

BASE_URL = "https://openrouter.ai/api/v1"
DEFAULT_TIMEOUT_S = 60.0


class OpenRouterError(Exception):
    """Base of every failure of this client."""


class OpenRouterConfigError(OpenRouterError):
    """A setting the call needs is missing or unusable, or what the caller passed cannot be sent as JSON;
    no request was made."""


class OpenRouterTransportError(OpenRouterError):
    """No answer: the connection failed or timed out."""


class OpenRouterStatusError(OpenRouterError):
    """An answer outside 2xx."""

    def __init__(self, status_code: int) -> None:
        super().__init__(f"OpenRouter answered HTTP {status_code}")
        self.status_code = status_code


class OpenRouterResponseError(OpenRouterError):
    """A 2xx answer that does not have the documented shape."""


@dataclass(frozen=True, slots=True)
class ToolCall:
    """One function call the model asked for. ``arguments`` is the JSON text the model wrote."""

    id: str
    name: str
    arguments: str


@dataclass(frozen=True, slots=True)
class ChatTurn:
    """One assistant message: text, tool calls, or both."""

    content: str | None
    tool_calls: tuple[ToolCall, ...]

    def as_message(self) -> dict[str, Any]:
        """The message to send back in the next request's history."""
        message: dict[str, Any] = {"role": "assistant", "content": self.content}
        if self.tool_calls:
            message["tool_calls"] = [
                {
                    "id": c.id,
                    "type": "function",
                    "function": {"name": c.name, "arguments": c.arguments},
                }
                for c in self.tool_calls
            ]
        return message


class OpenRouterClient:
    def __init__(
        self,
        settings: Settings,
        *,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not timeout_s > 0:
            raise ValueError("timeout_s must be positive")
        self._settings = settings
        self.timeout_s = timeout_s
        self._transport = transport

    async def chat(self, messages: Sequence[Mapping[str, str]]) -> str:
        """The text of the first choice for ``messages`` (``{"role": ..., "content": ...}``)."""
        model = _required(self._settings.openrouter_chat_model, "CEM_OPENROUTER_CHAT_MODEL")
        body = await self._post(
            "/chat/completions", {"model": model, "messages": [dict(m) for m in messages]}
        )
        try:
            content = body["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError):
            content = None
        if not isinstance(content, str):
            raise OpenRouterResponseError("OpenRouter's chat answer holds no message text")
        return content

    async def chat_with_tools(
        self,
        messages: Sequence[Mapping[str, Any]],
        tools: Sequence[Mapping[str, Any]] | None = None,
        *,
        max_tokens: int | None = None,
    ) -> ChatTurn:
        """One OpenAI-compatible chat turn with function ``tools`` (``{"type": "function", "function":
        {name, description, parameters}}``). ``messages`` may hold assistant ``tool_calls`` and
        ``{"role": "tool", "tool_call_id", "content"}`` replies. Without ``tools`` the model can only
        answer in text."""
        model = _required(self._settings.openrouter_chat_model, "CEM_OPENROUTER_CHAT_MODEL")
        payload: dict[str, Any] = {"model": model, "messages": [dict(m) for m in messages]}
        if tools:
            payload["tools"] = [dict(t) for t in tools]
        if max_tokens is not None:
            payload["max_tokens"] = max_tokens
        body = await self._post("/chat/completions", payload)
        turn = _turn(body)
        if turn is None:
            raise OpenRouterResponseError("OpenRouter's chat answer holds no message")
        return turn

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        """One vector per text, in the order of ``texts``."""
        model = _required(
            self._settings.openrouter_embedding_model, "CEM_OPENROUTER_EMBEDDING_MODEL"
        )
        body = await self._post("/embeddings", {"model": model, "input": list(texts)})
        vectors = _vectors(body.get("data"), len(texts))
        if vectors is None:
            raise OpenRouterResponseError(
                "OpenRouter's embeddings answer does not hold one vector per input"
            )
        return vectors

    async def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        secret = self._settings.openrouter_api_key
        key = _required(secret.get_secret_value() if secret else None, "CEM_OPENROUTER_API_KEY")
        # anything else would fail inside the HTTP library, whose error quotes the header
        if not (key.isascii() and key.isprintable() and " " not in key):
            raise OpenRouterConfigError("CEM_OPENROUTER_API_KEY is not a valid bearer token")
        # encoded here: the errors of an encoding that fails (a lone surrogate, a set) hold the text
        content: bytes | None = None
        with contextlib.suppress(TypeError, ValueError):
            content = json.dumps(
                payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ).encode("utf-8")
        if content is None:
            raise OpenRouterConfigError("the request cannot be encoded as JSON")
        failure: str | None = None
        try:
            async with httpx.AsyncClient(
                base_url=BASE_URL, timeout=self.timeout_s, transport=self._transport
            ) as client:
                response = await client.post(
                    path,
                    content=content,
                    headers={
                        "Authorization": f"Bearer {key}",
                        "Content-Type": "application/json",
                    },
                )
        except httpx.HTTPError as exc:
            failure = type(exc).__name__
        if failure is not None:
            raise OpenRouterTransportError(f"OpenRouter request failed: {failure}")
        if not response.is_success:
            raise OpenRouterStatusError(response.status_code)
        try:
            body = response.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            raise OpenRouterResponseError("OpenRouter's answer is not a JSON object")
        return body


def _required(value: str | None, name: str) -> str:
    text = (value or "").strip()
    if not text:
        raise OpenRouterConfigError(f"{name} is not set")
    return text


def _turn(body: dict[str, Any]) -> ChatTurn | None:
    """The first choice's message as a ``ChatTurn``, or None when it has neither text nor calls
    in the documented shape."""
    try:
        message = body["choices"][0]["message"]
    except (KeyError, IndexError, TypeError):
        return None
    if not isinstance(message, dict):
        return None
    content = message.get("content")
    if content is not None and not isinstance(content, str):
        return None
    raw_calls = message.get("tool_calls") or []
    if not isinstance(raw_calls, list):
        return None
    calls: list[ToolCall] = []
    for raw in raw_calls:
        function = raw.get("function") if isinstance(raw, dict) else None
        if not isinstance(function, dict):
            return None
        call_id, name, arguments = raw.get("id"), function.get("name"), function.get("arguments")
        if not (isinstance(call_id, str) and isinstance(name, str) and isinstance(arguments, str)):
            return None
        calls.append(ToolCall(call_id, name, arguments))
    if content is None and not calls:
        return None
    return ChatTurn(content, tuple(calls))


def _vectors(data: object, count: int) -> list[list[float]] | None:
    """``data[i].embedding`` ordered by ``data[i].index``, or ``None`` when that is not ``count``
    non-empty lists of numbers with the indexes 0 to count - 1."""
    if not isinstance(data, list) or len(data) != count:
        return None
    by_index: dict[int, list[float]] = {}
    for item in data:
        if not isinstance(item, dict):
            return None
        index, vector = item.get("index"), item.get("embedding")
        if type(index) is not int or not isinstance(vector, list) or not vector:
            return None
        if not all(type(x) in (int, float) for x in vector):
            return None
        by_index[index] = [float(x) for x in vector]
    if sorted(by_index) != list(range(count)):
        return None
    return [by_index[i] for i in range(count)]
