"""OpenRouter tool calling against a fake transport."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from cem.config import Settings
from cem.llm.openrouter import (
    OpenRouterClient,
    OpenRouterResponseError,
    OpenRouterStatusError,
    ToolCall,
)

KEY = "sk-or-test-KEYCANARY-0123456789"
TOOLS = [{"type": "function", "function": {"name": "t", "description": "d", "parameters": {}}}]
MESSAGES = [{"role": "user", "content": "PROMPTCANARY"}]


def _client(body: Any, seen: list[httpx.Request] | None = None) -> OpenRouterClient:
    def handler(request: httpx.Request) -> httpx.Response:
        if seen is not None:
            seen.append(request)
        return httpx.Response(200, json=body)

    settings = Settings(
        _env_file=None, environment="dev", openrouter_api_key=KEY, openrouter_chat_model="v/chat"
    )
    return OpenRouterClient(settings, transport=httpx.MockTransport(handler))


def _message(**fields: Any) -> dict[str, Any]:
    return {"choices": [{"message": {"role": "assistant", **fields}}]}


CALL = {"id": "c1", "type": "function", "function": {"name": "t", "arguments": '{"a": 1}'}}


async def test_the_request_carries_the_tools_and_the_history() -> None:
    seen: list[httpx.Request] = []
    await _client(_message(content="hi"), seen).chat_with_tools(MESSAGES, TOOLS)
    sent = json.loads(seen[0].content)
    assert sent["tools"] == TOOLS and sent["messages"] == MESSAGES and sent["model"] == "v/chat"


async def test_without_tools_the_field_is_left_out() -> None:
    seen: list[httpx.Request] = []
    await _client(_message(content="hi"), seen).chat_with_tools(MESSAGES, None)
    assert "tools" not in json.loads(seen[0].content)


async def test_tool_calls_are_parsed_and_rebuilt_for_the_history() -> None:
    turn = await _client(_message(content=None, tool_calls=[CALL])).chat_with_tools(MESSAGES, TOOLS)
    assert turn.content is None and turn.tool_calls == (ToolCall("c1", "t", '{"a": 1}'),)
    assert turn.as_message() == {"role": "assistant", "content": None, "tool_calls": [CALL]}


async def test_a_text_answer_has_no_calls() -> None:
    turn = await _client(_message(content="done")).chat_with_tools(MESSAGES, TOOLS)
    assert turn.content == "done" and turn.tool_calls == ()
    assert "tool_calls" not in turn.as_message()


@pytest.mark.parametrize(
    "body",
    [
        {"choices": []},
        _message(content=None),
        _message(content=5),
        _message(content="x", tool_calls="no"),
        _message(content=None, tool_calls=[{"id": "c", "function": {"name": "t"}}]),
        _message(
            content=None, tool_calls=[{"id": 1, "function": {"name": "t", "arguments": "{}"}}]
        ),
    ],
)
async def test_a_malformed_answer_is_a_response_error_without_text(body: dict[str, Any]) -> None:
    with pytest.raises(OpenRouterResponseError) as caught:
        await _client(body).chat_with_tools(MESSAGES, TOOLS)
    assert "PROMPTCANARY" not in str(caught.value) and KEY not in str(caught.value)


async def test_a_refusal_is_a_status_error() -> None:
    settings = Settings(
        _env_file=None, environment="dev", openrouter_api_key=KEY, openrouter_chat_model="v/chat"
    )
    client = OpenRouterClient(
        settings, transport=httpx.MockTransport(lambda r: httpx.Response(429, text=KEY))
    )
    with pytest.raises(OpenRouterStatusError) as caught:
        await client.chat_with_tools(MESSAGES, TOOLS)
    assert KEY not in str(caught.value)


async def test_max_tokens_is_sent_when_given_and_left_out_otherwise() -> None:
    seen: list[httpx.Request] = []
    client = _client(_message(content="hi"), seen)
    await client.chat_with_tools(MESSAGES, None, max_tokens=500)
    await client.chat_with_tools(MESSAGES, None)
    assert json.loads(seen[0].content)["max_tokens"] == 500
    assert "max_tokens" not in json.loads(seen[1].content)
