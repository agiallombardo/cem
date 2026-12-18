"""The tool-calling loop against a scripted fake model."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

import httpx
import pytest

from cem.agent.cube import CubeClient
from cem.agent.loop import MAX_TOOL_ROUNDS, AgentLoopError, run
from cem.agent.records import RecordsClient
from cem.agent.tools import Toolbox
from cem.config import Settings
from cem.llm.openrouter import ChatTurn, ToolCall

SETTINGS = Settings(
    _env_file=None,
    environment="dev",
    agent_api_url="http://cem.test",
    agent_api_key="read-key-0000000000",
    cube_api_url="http://cube.test",
    cube_api_secret="cube-secret-0000000000",
)
FEEDS = [
    {"feed_id": 1, "source_system": "s", "entity": "e", "health": "healthy", "health_reason": "ok"}
]


class FakeModel:
    """Replays ``turns``; records what each request held."""

    def __init__(self, turns: list[ChatTurn]) -> None:
        self.turns = list(turns)
        self.requests: list[tuple[list[dict[str, Any]], bool]] = []
        self.max_tokens: list[int | None] = []

    async def chat_with_tools(
        self,
        messages: Sequence[Mapping[str, Any]],
        tools: Sequence[Mapping[str, Any]] | None = None,
        *,
        max_tokens: int | None = None,
    ) -> ChatTurn:
        self.max_tokens.append(max_tokens)
        self.requests.append(([dict(m) for m in messages], bool(tools)))
        return self.turns.pop(0)


def _box() -> Toolbox:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/feeds/health"):
            return httpx.Response(200, json=FEEDS)
        return httpx.Response(500)

    transport = httpx.MockTransport(handler)
    return Toolbox(
        RecordsClient(SETTINGS, transport=transport), CubeClient(SETTINGS, transport=transport)
    )


def _calls(*names: str, prefix: str = "c") -> ChatTurn:
    return ChatTurn(None, tuple(ToolCall(f"{prefix}{i}", n, "{}") for i, n in enumerate(names)))


def _final(text: str, show: list[str]) -> ChatTurn:
    return ChatTurn(json.dumps({"text": text, "show": show}), ())


async def test_a_tool_round_then_a_final_answer_with_the_chosen_results() -> None:
    model = FakeModel(
        [_calls("feed_health", "late_feeds"), _final("All feeds are healthy.", ["c0"])]
    )
    answer = await run(model, _box(), "how are the feeds?")
    assert answer.text == "All feeds are healthy." and answer.tool_calls == 2
    assert [o.tool for o in answer.shown] == ["feed_health"]  # c1 failed and was not asked for
    second_request, offered = model.requests[1]
    assert offered
    roles = [m["role"] for m in second_request]
    assert roles == ["system", "user", "assistant", "tool", "tool"]
    assert json.loads(second_request[3]["content"]) == FEEDS
    assert json.loads(second_request[4]["content"]) == {
        "error": "the read failed: RecordsUnavailableError"
    }
    assert "tool results" in second_request[0]["content"]


async def test_the_model_cannot_show_a_result_that_failed_or_does_not_exist() -> None:
    model = FakeModel([_calls("late_feeds", "feed_health"), _final("x", ["c0", "nope", "c1"])])
    answer = await run(model, _box(), "q")
    assert [o.call_id for o in answer.shown] == ["c1"]


async def test_a_reply_that_is_not_json_is_the_text_and_every_good_result_is_shown() -> None:
    model = FakeModel([_calls("feed_health"), ChatTurn("Everything is fine.", ())])
    answer = await run(model, _box(), "q")
    assert answer.text == "Everything is fine." and [o.tool for o in answer.shown] == [
        "feed_health"
    ]


async def test_a_fenced_json_reply_is_read() -> None:
    reply = '```json\n{"text": "ok", "show": []}\n```'
    answer = await run(FakeModel([ChatTurn(reply, ())]), _box(), "q")
    assert answer.text == "ok" and answer.shown == []


async def test_at_most_six_tool_rounds_then_the_model_must_answer_without_tools() -> None:
    turns = [_calls("feed_health", prefix=f"r{n}-") for n in range(MAX_TOOL_ROUNDS)]
    model = FakeModel([*turns, _final("done", [])])
    answer = await run(model, _box(), "q")
    assert answer.text == "done" and answer.tool_calls == MAX_TOOL_ROUNDS
    assert [tools for _, tools in model.requests] == [True] * MAX_TOOL_ROUNDS + [False]


async def test_a_model_that_keeps_calling_tools_after_the_last_round_is_stopped() -> None:
    turns = [_calls("feed_health", prefix=f"r{n}-") for n in range(MAX_TOOL_ROUNDS + 1)]
    model = FakeModel(turns)
    with pytest.raises(AgentLoopError):
        await run(model, _box(), "q")
    assert len(model.requests) == MAX_TOOL_ROUNDS + 1


async def test_bad_tool_arguments_go_back_to_the_model_as_an_error_it_can_fix() -> None:
    bad = ChatTurn(None, (ToolCall("a", "customer_tickets", '{"customer_id": "x"}'),))
    model = FakeModel([bad, _final("could not", [])])
    await run(model, _box(), "q")
    tool_message = model.requests[1][0][-1]
    assert (
        tool_message["role"] == "tool"
        and "customer_id" in json.loads(tool_message["content"])["error"]
    )


async def test_too_many_calls_in_one_round_are_refused_beyond_the_cap() -> None:
    many = _calls(*["feed_health"] * 10)
    model = FakeModel([many, _final("x", [])])
    answer = await run(model, _box(), "q")
    assert answer.tool_calls == 10
    last = json.loads(model.requests[1][0][-1]["content"])
    assert last == {"error": "too many calls in one round"}


async def test_max_tokens_is_sent_on_every_model_call() -> None:
    model = FakeModel([_calls("feed_health"), _final("x", [])])
    await run(model, _box(), "q", max_tokens=321)
    assert model.max_tokens == [321, 321]


async def test_tool_budget_refuses_further_calls_and_forces_the_final_answer() -> None:
    model = FakeModel([_calls("feed_health", "feed_health", "feed_health"), _final("x", [])])
    answer = await run(model, _box(), "q", max_tool_calls=2)
    assert answer.tool_calls == 3
    third = json.loads(model.requests[1][0][-1]["content"])
    assert third == {"error": "tool budget exhausted"}
    assert [tools for _, tools in model.requests] == [True, False]  # the next turn offers no tools


async def test_a_model_that_ignores_the_spent_budget_is_stopped() -> None:
    model = FakeModel([_calls("feed_health"), _calls("feed_health", prefix="z")])
    with pytest.raises(AgentLoopError):
        await run(model, _box(), "q", max_tool_calls=1)
