"""The Cube REST client against a fake transport: token shape, parameters, "Continue wait"."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from typing import Any

import httpx
import pytest

from cem.agent.cube import (
    MAX_ATTEMPTS,
    TOKEN_TTL_S,
    CubeClient,
    CubeConfigError,
    CubeUnavailableError,
    sign_token,
)
from cem.config import Settings

SECRET = "cube-secret-CANARY-0123456789"
QUERY = {"measures": ["tickets.opened_count"]}


def _settings(**over: Any) -> Settings:
    values = {
        "environment": "dev",
        "cube_api_url": "http://cube.test:4000/",
        "cube_api_secret": SECRET,
    }
    return Settings(_env_file=None, **{**values, **over})


def _b64d(part: str) -> bytes:
    return base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))


class _Sleeps:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


def test_the_token_is_a_short_lived_hs256_jwt_signed_with_the_secret() -> None:
    token = sign_token(SECRET, now=1_800_000_000)
    head, body, signature = token.split(".")
    assert json.loads(_b64d(head)) == {"alg": "HS256", "typ": "JWT"}
    claims = json.loads(_b64d(body))
    assert claims == {"iat": 1_800_000_000, "exp": 1_800_000_000 + TOKEN_TTL_S}
    expected = hmac.new(SECRET.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()
    assert _b64d(signature) == expected
    assert "=" not in token


async def test_load_sends_the_query_and_a_verifiable_token_and_returns_the_rows() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"data": [{"tickets.opened_count": "3"}]})

    client = CubeClient(_settings(), transport=httpx.MockTransport(handler))
    assert await client.load(QUERY) == [{"tickets.opened_count": "3"}]
    [request] = seen
    assert request.url.path == "/cubejs-api/v1/load"
    assert json.loads(request.url.params["query"]) == QUERY
    head, body, signature = request.headers["Authorization"].split(".")
    expected = hmac.new(SECRET.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()
    assert _b64d(signature) == expected


async def test_continue_wait_is_retried_with_a_pause_and_then_succeeds() -> None:
    answers = [{"error": "Continue wait"}, {"error": "Continue wait"}, {"data": [{"x": 1}]}]
    sleeps = _Sleeps()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=answers.pop(0))

    client = CubeClient(_settings(), transport=httpx.MockTransport(handler), sleep=sleeps)
    assert await client.load(QUERY) == [{"x": 1}]
    assert len(sleeps.calls) == 2 and not answers


async def test_continue_wait_forever_stops_after_a_bounded_number_of_requests() -> None:
    count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal count
        count += 1
        return httpx.Response(200, json={"error": "Continue wait"})

    client = CubeClient(_settings(), transport=httpx.MockTransport(handler), sleep=_Sleeps())
    with pytest.raises(CubeUnavailableError):
        await client.load(QUERY)
    assert count == MAX_ATTEMPTS


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(500, text=SECRET),
        httpx.Response(200, text="not json"),
        httpx.Response(200, json=["no"]),
        httpx.Response(200, json={"error": "Error: " + SECRET}),
        httpx.Response(200, json={"nodata": 1}),
    ],
)
async def test_failures_are_one_fixed_error_that_holds_no_secret(response: httpx.Response) -> None:
    client = CubeClient(_settings(), transport=httpx.MockTransport(lambda r: response))
    with pytest.raises(CubeUnavailableError) as caught:
        await client.load(QUERY)
    assert SECRET not in str(caught.value) and caught.value.__cause__ is None


async def test_a_transport_failure_is_reported_by_class_name_only() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom " + request.headers["Authorization"])

    client = CubeClient(_settings(), transport=httpx.MockTransport(handler))
    with pytest.raises(CubeUnavailableError) as caught:
        await client.load(QUERY)
    assert str(caught.value) == "Cube request failed: ConnectError"
    assert caught.value.__cause__ is None and caught.value.__context__ is None


@pytest.mark.parametrize("over", [{"cube_api_url": None}, {"cube_api_secret": None}])
async def test_a_missing_setting_makes_no_request(over: dict[str, Any]) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("no request expected")

    client = CubeClient(_settings(**over), transport=httpx.MockTransport(handler))
    with pytest.raises(CubeConfigError):
        await client.load(QUERY)


async def test_continue_wait_is_bounded_by_elapsed_time_too() -> None:
    now = 0.0
    count = 0

    class Sleep:
        async def __call__(self, seconds: float) -> None:
            nonlocal now
            now += 10.0  # each wait costs far more than WAIT_S

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal count
        count += 1
        return httpx.Response(200, json={"error": "Continue wait"})

    client = CubeClient(
        _settings(),
        transport=httpx.MockTransport(handler),
        sleep=Sleep(),
        clock=lambda: now,
        max_wait_s=25.0,
    )
    with pytest.raises(CubeUnavailableError):
        await client.load(QUERY)
    assert count == 4  # t=0, 10, 20, 30; at t=30 no time is left to wait (far under MAX_ATTEMPTS)
