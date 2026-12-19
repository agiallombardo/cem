"""POST /api/v1/agent/ask and `cem agent ask`: auth, missing settings, upstream failure, the answer."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from cem import cli
from cem.agent import service
from cem.agent.loop import AgentLoopError
from cem.config import Settings, get_settings
from cem.llm.openrouter import OpenRouterStatusError
from cem.main import create_app
from tests.conftest import API_KEYS, APP_KEY, OTHER_KEY, auth

ASK = "/api/v1/agent/ask"
ANSWER = {"text": "All good.", "messages": [{"version": "v0.9", "createSurface": {}}]}


def _client(**over: Any) -> TestClient:
    settings = Settings(_env_file=None, environment="dev", api_keys=API_KEYS, **over)  # type: ignore[call-arg]
    return TestClient(create_app(settings, configure_logs=False), raise_server_exceptions=False)


def test_it_needs_a_key_and_a_question() -> None:
    client = _client()
    assert client.post(ASK, json={"question": "hi"}).status_code == 401
    assert client.post(ASK, json={}, headers=auth(OTHER_KEY)).status_code == 422
    assert client.post(ASK, json={"question": "  "}, headers=auth(OTHER_KEY)).status_code == 422
    assert (
        client.post(ASK, json={"question": "x", "sql": "y"}, headers=auth(OTHER_KEY)).status_code
        == 422
    )


def test_missing_settings_are_a_503_that_names_variables_only() -> None:
    r = _client(openrouter_api_key="sk-secret-CANARY-0000").post(
        ASK, json={"question": "hi"}, headers=auth(OTHER_KEY)
    )
    assert r.status_code == 503 and r.json()["error"]["code"] == "agent_not_configured"
    message = r.json()["error"]["message"]
    assert "CEM_CUBE_API_SECRET" in message and "CEM_OPENROUTER_API_KEY" not in message
    assert "CANARY" not in r.text


def test_a_read_key_gets_the_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    async def fake_ask(settings: Settings, question: str, **kw: Any) -> dict[str, Any]:
        seen.append(question)
        return ANSWER

    monkeypatch.setattr(service, "ask", fake_ask)
    for key in (OTHER_KEY, APP_KEY):
        r = _client().post(ASK, json={"question": " who is late? "}, headers=auth(key))
        assert r.status_code == 200 and r.json() == ANSWER
    assert seen == ["who is late?"] * 2


@pytest.mark.parametrize("exc", [OpenRouterStatusError(429), AgentLoopError("x")])
def test_a_model_failure_is_a_502_with_a_fixed_message(
    monkeypatch: pytest.MonkeyPatch, exc: Exception
) -> None:
    async def fail(*a: Any, **k: Any) -> dict[str, Any]:
        raise exc

    monkeypatch.setattr(service, "ask", fail)
    r = _client().post(ASK, json={"question": "hi"}, headers=auth(OTHER_KEY))
    assert r.status_code == 502 and r.json()["error"]["code"] == "agent_upstream_error"


# ---- the CLI ---------------------------------------------------------------------------------------


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("CEM_ENVIRONMENT", "dev")
    monkeypatch.setenv("CEM_LOG_LEVEL", "CRITICAL")
    for name in ("OPENROUTER_API_KEY", "OPENROUTER_CHAT_MODEL", "AGENT_API_URL", "AGENT_API_KEY",
                 "CUBE_API_URL", "CUBE_API_SECRET"):  # fmt: skip
        monkeypatch.delenv(f"CEM_{name}", raising=False)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_the_cli_exits_2_naming_the_missing_settings(env: None) -> None:
    result = CliRunner().invoke(cli.app, ["agent", "ask", "hello"])
    assert result.exit_code == cli.EXIT_BAD_INPUT
    assert "agent_not_configured" in result.output and "CEM_CUBE_API_URL" in result.output


def test_the_cli_prints_the_same_json_as_the_api(
    env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_ask(settings: Settings, question: str, **kw: Any) -> dict[str, Any]:
        return {**ANSWER, "text": question}

    monkeypatch.setattr(service, "ask", fake_ask)
    result = CliRunner().invoke(cli.app, ["agent", "ask", "what now"])
    assert result.exit_code == 0 and json.loads(result.output) == {**ANSWER, "text": "what now"}


def test_the_cli_refuses_a_blank_question_and_reports_a_model_failure_by_class(
    env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert CliRunner().invoke(cli.app, ["agent", "ask", "   "]).exit_code == cli.EXIT_BAD_INPUT

    async def fail(*a: Any, **k: Any) -> dict[str, Any]:
        raise OpenRouterStatusError(500)

    monkeypatch.setattr(service, "ask", fail)
    result = CliRunner().invoke(cli.app, ["agent", "ask", "hi"])
    assert result.exit_code == cli.EXIT_FAILED and "OpenRouterStatusError" in result.output


async def test_the_whole_ask_has_a_deadline_that_ends_as_an_agent_error() -> None:
    import asyncio

    from cem.agent.loop import AgentTimeoutError

    class Slow:
        async def chat_with_tools(self, *a: Any, **k: Any) -> Any:
            await asyncio.sleep(5)

    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        environment="dev",
        agent_api_url="http://cem.test",
        agent_api_key="read-key-0000000000",
        cube_api_url="http://cube.test",
        cube_api_secret="cube-secret-0000000000",
        openrouter_api_key="sk-or-test-0000000000",
        openrouter_chat_model="v/chat",
        agent_timeout_s=0.05,
    )
    with pytest.raises(AgentTimeoutError):
        await service.ask(settings, "hi", model=Slow())


# ---- concurrency cap -------------------------------------------------------------------------------


def test_a_busy_agent_answers_503_agent_busy_and_a_free_one_is_unaffected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.api.v1 import agent as route

    async def fake_ask(settings: Settings, question: str, **kw: Any) -> dict[str, Any]:
        return ANSWER

    monkeypatch.setattr(service, "ask", fake_ask)
    client = _client(agent_max_concurrency=1)
    assert client.post(ASK, json={"question": "hi"}, headers=auth(OTHER_KEY)).status_code == 200
    held = route._semaphore(1)
    assert held._value == 1  # the slot came back after the answer
    held._value = 0  # an ask is running
    r = client.post(ASK, json={"question": "hi"}, headers=auth(OTHER_KEY))
    assert r.status_code == 503 and r.json()["error"]["code"] == "agent_busy"
    held._value = 1
    assert client.post(ASK, json={"question": "hi"}, headers=auth(OTHER_KEY)).status_code == 200


@pytest.mark.parametrize(
    "exc", [OpenRouterStatusError(500), service.AgentNotConfiguredError(["X"])]
)
def test_the_slot_is_released_after_an_error(
    monkeypatch: pytest.MonkeyPatch, exc: Exception
) -> None:
    from cem.api.v1 import agent as route

    async def fail(*a: Any, **k: Any) -> dict[str, Any]:
        raise exc

    monkeypatch.setattr(service, "ask", fail)
    client = _client(agent_max_concurrency=2)
    for _ in range(4):  # more failures than slots: a leak would turn the later ones into agent_busy
        r = client.post(ASK, json={"question": "hi"}, headers=auth(OTHER_KEY))
        assert r.status_code in (502, 503) and r.json()["error"]["code"] != "agent_busy"
    assert route._semaphore(2)._value == 2


def test_the_slot_is_released_after_a_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    from cem.agent.loop import AgentTimeoutError
    from cem.api.v1 import agent as route

    async def slow(*a: Any, **k: Any) -> dict[str, Any]:
        raise AgentTimeoutError("deadline")

    monkeypatch.setattr(service, "ask", slow)
    client = _client(agent_max_concurrency=1)
    for _ in range(3):
        r = client.post(ASK, json={"question": "hi"}, headers=auth(OTHER_KEY))
        assert r.status_code == 502 and r.json()["error"]["code"] == "agent_upstream_error"
    assert route._semaphore(1)._value == 1
