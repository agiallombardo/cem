"""The OpenRouter client, against a fake transport: no network and no real key."""

from __future__ import annotations

import json
import traceback
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from cem.config import Settings
from cem.llm.openrouter import (
    OpenRouterClient,
    OpenRouterConfigError,
    OpenRouterError,
    OpenRouterResponseError,
    OpenRouterStatusError,
    OpenRouterTransportError,
)

KEY = "sk-or-test-KEYCANARY-0123456789"
PROMPT = "PROMPTCANARY"
ANSWER = "ANSWERCANARY"
Handler = Callable[[httpx.Request], httpx.Response]


def _settings(**over: Any) -> Settings:
    values: dict[str, Any] = {
        "environment": "dev",
        "openrouter_api_key": KEY,
        "openrouter_chat_model": "vendor/chat",
        "openrouter_embedding_model": "vendor/embed",
        **over,
    }
    return Settings(_env_file=None, **values)


def _client(handler: Handler, **over: Any) -> OpenRouterClient:
    return OpenRouterClient(_settings(**over), transport=httpx.MockTransport(handler))


def _recording(body: Any, seen: list[httpx.Request]) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=body)

    return handler


def _chat_body(content: Any = ANSWER) -> dict[str, Any]:
    return {"choices": [{"index": 0, "message": {"role": "assistant", "content": content}}]}


MESSAGES = [{"role": "user", "content": PROMPT}]


def _assert_clean(error: BaseException) -> None:
    """Neither the message, the traceback text nor a chained exception holds a secret or a text."""
    shown = str(error) + repr(error) + "".join(traceback.format_exception(error))
    for canary in (KEY, "KEYCANARY", PROMPT, ANSWER):
        assert canary not in shown
    # an httpx error carries the request (and its Authorization header), a JSON error the body
    assert error.__cause__ is None
    assert error.__context__ is None


async def test_chat_request_and_answer() -> None:
    seen: list[httpx.Request] = []
    client = _client(_recording(_chat_body(), seen))
    assert await client.chat(MESSAGES) == ANSWER
    (request,) = seen
    assert request.method == "POST"
    assert str(request.url) == "https://openrouter.ai/api/v1/chat/completions"
    assert request.headers["authorization"] == f"Bearer {KEY}"
    assert request.headers["content-type"] == "application/json"
    assert json.loads(request.content) == {"model": "vendor/chat", "messages": MESSAGES}


async def test_embeddings_request_and_answer_in_input_order() -> None:
    seen: list[httpx.Request] = []
    body = {"data": [{"index": 1, "embedding": [3, 4.5]}, {"index": 0, "embedding": [1.0, 2.0]}]}
    client = _client(_recording(body, seen))
    assert await client.embed(["a", "b"]) == [[1.0, 2.0], [3.0, 4.5]]
    (request,) = seen
    assert str(request.url) == "https://openrouter.ai/api/v1/embeddings"
    assert request.headers["authorization"] == f"Bearer {KEY}"
    assert json.loads(request.content) == {"model": "vendor/embed", "input": ["a", "b"]}


def test_the_timeout_is_set_and_must_be_positive() -> None:
    assert _client(_recording({}, [])).timeout_s == 60.0
    with pytest.raises(ValueError):
        OpenRouterClient(_settings(), timeout_s=0)


@pytest.mark.parametrize("status", [301, 401, 402, 429, 500, 503])
async def test_a_non_2xx_answer_is_a_status_error_without_the_body(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"error": {"code": status, "message": PROMPT + KEY}})

    with pytest.raises(OpenRouterStatusError) as caught:
        await _client(handler).chat(MESSAGES)
    assert caught.value.status_code == status
    assert str(status) in str(caught.value)
    _assert_clean(caught.value)


@pytest.mark.parametrize("failure", [httpx.ConnectError, httpx.ReadTimeout])
async def test_a_transport_failure(failure: type[httpx.RequestError]) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise failure(f"boom {KEY} {PROMPT}", request=request)

    with pytest.raises(OpenRouterTransportError) as caught:
        await _client(handler).chat(MESSAGES)
    assert failure.__name__ in str(caught.value)
    _assert_clean(caught.value)


@pytest.mark.parametrize(
    "content",
    [
        f"not json {ANSWER}".encode(),
        b"\xff\xfe",
        b"[]",
        b"{}",
        json.dumps({"error": {"code": 502, "message": ANSWER}}).encode(),
        json.dumps({"choices": []}).encode(),
        json.dumps({"choices": [{"message": {}}]}).encode(),
        json.dumps(_chat_body(None)).encode(),
        json.dumps(_chat_body([ANSWER])).encode(),
    ],
)
async def test_a_malformed_chat_answer(content: bytes) -> None:
    client = _client(lambda request: httpx.Response(200, content=content))
    with pytest.raises(OpenRouterResponseError) as caught:
        await client.chat(MESSAGES)
    _assert_clean(caught.value)


@pytest.mark.parametrize(
    "data",
    [
        None,
        [],
        [{"index": 0, "embedding": [1.0]}],  # one of two
        [{"index": 0, "embedding": [1.0]}, {"index": 0, "embedding": [1.0]}],
        [{"index": 0, "embedding": [1.0]}, {"index": 2, "embedding": [1.0]}],
        [{"index": 0, "embedding": [1.0]}, {"index": 1, "embedding": []}],
        [{"index": 0, "embedding": [1.0]}, {"index": 1, "embedding": [ANSWER]}],
        [{"index": 0, "embedding": [1.0]}, {"index": 1, "embedding": "AAAA"}],
        [{"index": 0, "embedding": [1.0]}, {"index": 1, "embedding": [True]}],
        [{"index": 0, "embedding": [1.0]}, ANSWER],
    ],
)
async def test_a_malformed_embeddings_answer(data: Any) -> None:
    client = _client(_recording({"data": data}, []))
    with pytest.raises(OpenRouterResponseError) as caught:
        await client.embed(["a", "b"])
    _assert_clean(caught.value)


@pytest.mark.parametrize(
    ("over", "call", "named"),
    [
        ({"openrouter_api_key": None}, "chat", "CEM_OPENROUTER_API_KEY"),
        ({"openrouter_api_key": "  "}, "embed", "CEM_OPENROUTER_API_KEY"),
        ({"openrouter_api_key": f"{KEY}\nx"}, "chat", "CEM_OPENROUTER_API_KEY"),
        ({"openrouter_api_key": f"{KEY}é"}, "chat", "CEM_OPENROUTER_API_KEY"),
        ({"openrouter_chat_model": None}, "chat", "CEM_OPENROUTER_CHAT_MODEL"),
        ({"openrouter_chat_model": ""}, "chat", "CEM_OPENROUTER_CHAT_MODEL"),
        ({"openrouter_embedding_model": None}, "embed", "CEM_OPENROUTER_EMBEDDING_MODEL"),
    ],
)
async def test_a_missing_or_unusable_setting_fails_before_any_request(
    over: dict[str, Any], call: str, named: str
) -> None:
    seen: list[httpx.Request] = []
    client = _client(_recording({}, seen), **over)
    with pytest.raises(OpenRouterConfigError, match=named) as caught:
        await (client.chat(MESSAGES) if call == "chat" else client.embed([PROMPT]))
    assert isinstance(caught.value, OpenRouterError)
    assert seen == []
    _assert_clean(caught.value)


def test_the_settings_are_optional_and_the_key_is_a_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in ("API_KEY", "CHAT_MODEL", "EMBEDDING_MODEL"):
        monkeypatch.delenv(f"CEM_OPENROUTER_{name}", raising=False)
    bare = Settings(_env_file=None, environment="dev")
    assert bare.openrouter_api_key is None
    assert bare.openrouter_chat_model is None and bare.openrouter_embedding_model is None
    monkeypatch.setenv("CEM_OPENROUTER_API_KEY", KEY)
    loaded = Settings(_env_file=None, environment="dev")
    assert loaded.openrouter_api_key is not None
    assert loaded.openrouter_api_key.get_secret_value() == KEY
    assert "KEYCANARY" not in repr(loaded)


@pytest.mark.parametrize(
    ("call", "value"),
    [
        ("chat", [{"role": "user", "content": PROMPT + "\udcff"}]),
        ("chat", [{"role": "user", "content": {PROMPT}}]),
        ("chat", [{"role": "user", "content": float("nan"), "name": PROMPT}]),
        ("embed", [PROMPT + "\udcff"]),
        ("embed", [PROMPT.encode()]),
    ],
)
async def test_an_unencodable_request_fails_before_any_request_and_holds_no_text(
    call: str, value: Any
) -> None:
    seen: list[httpx.Request] = []
    client = _client(_recording({}, seen))
    with pytest.raises(OpenRouterConfigError) as caught:
        await (client.chat(value) if call == "chat" else client.embed(value))
    assert seen == []
    _assert_clean(caught.value)


async def test_non_ascii_text_is_sent_as_utf8() -> None:
    seen: list[httpx.Request] = []
    client = _client(_recording(_chat_body(), seen))
    await client.chat([{"role": "user", "content": "héllo \U0001f600"}])
    assert "héllo \U0001f600".encode() in seen[0].content
    assert seen[0].headers["content-type"] == "application/json"
