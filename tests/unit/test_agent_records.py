"""The agent's CEM API client against a fake transport: read key, paths, no leaked key."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from cem.agent.records import RecordsClient, RecordsConfigError, RecordsUnavailableError
from cem.config import Settings

KEY = "agent-read-key-CANARY-0001"


def _settings(**over: Any) -> Settings:
    values = {"environment": "dev", "agent_api_url": "http://cem.test/", "agent_api_key": KEY}
    return Settings(_env_file=None, **{**values, **over})


def _client(seen: list[httpx.Request], body: Any = None, status: int = 200) -> RecordsClient:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(status, json=[] if body is None else body)

    return RecordsClient(_settings(), transport=httpx.MockTransport(handler))


async def test_every_call_is_a_get_with_the_read_key_on_the_documented_path() -> None:
    seen: list[httpx.Request] = []
    c = _client(seen)
    await c.lookup("abc 1")
    await c.feed_health()
    await c.late_feeds()
    await c.customer_tickets(7, 5)
    await c.customer_contracts(7)
    await c.offboarding_gaps(7)
    await c.offboarding_due(3)
    assert {r.method for r in seen} == {"GET"}
    assert {r.headers["Authorization"] for r in seen} == {f"Bearer {KEY}"}
    assert [(r.url.path, dict(r.url.params)) for r in seen] == [
        ("/api/v1/customers/lookup", {"key": "abc 1"}),
        ("/api/v1/feeds/health", {}),
        ("/api/v1/feeds/late", {}),
        ("/api/v1/customers/7/tickets", {"limit": "5"}),
        ("/api/v1/customers/7/contracts", {}),
        ("/api/v1/customers/7/offboarding-gaps", {}),
        ("/api/v1/offboarding/due", {"limit": "3"}),
    ]


async def test_a_refusal_carries_the_status_and_nothing_else() -> None:
    c = _client([], body={"error": {"message": KEY}}, status=404)
    with pytest.raises(RecordsUnavailableError) as caught:
        await c.customer_contracts(1)
    assert caught.value.status_code == 404
    assert KEY not in str(caught.value)


async def test_a_transport_failure_holds_no_key() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout(request.headers["Authorization"])

    c = RecordsClient(_settings(), transport=httpx.MockTransport(handler))
    with pytest.raises(RecordsUnavailableError) as caught:
        await c.feed_health()
    assert str(caught.value) == "CEM API request failed: ReadTimeout"
    assert caught.value.__cause__ is None and caught.value.__context__ is None


@pytest.mark.parametrize("over", [{"agent_api_url": None}, {"agent_api_key": None}])
async def test_missing_settings_make_no_request(over: dict[str, Any]) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("no request expected")

    c = RecordsClient(_settings(**over), transport=httpx.MockTransport(handler))
    with pytest.raises(RecordsConfigError):
        await c.feed_health()
