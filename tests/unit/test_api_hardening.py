"""Body cap, bounded 422, Retry-After on 503, complete Allow, clipped ids, readiness timeout."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from cem.api.body_limit import MAX_BODY_BYTES
from tests.conftest import FakeEngine, auth

JOBS = "/api/v1/ingest/jobs"
BODY = {"kind": "manual", "source_system": "sf", "entity": "account"}


# ---- request body cap (I2) ---------------------------------------------------------------------


def test_a_declared_oversized_body_is_413_in_the_house_shape_before_auth(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    r = client.post(
        JOBS, content=b" " * (MAX_BODY_BYTES + 1), headers={"Content-Type": "application/json"}
    )
    assert r.status_code == 413
    err = r.json()["error"]
    assert err["code"] == "payload_too_large" and "1048576" in err["message"]
    assert err["request_id"] == r.headers["X-Request-ID"]
    assert fake_engine.conn.calls == []  # nothing reached the database


def test_a_chunked_oversized_body_is_413_while_it_streams(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    def chunks() -> Iterator[bytes]:
        for _ in range(MAX_BODY_BYTES // 65536 + 2):
            yield b" " * 65536

    h = {"Content-Type": "application/json", **auth(actor="jane")}
    r = client.post(JOBS, content=chunks(), headers=h)
    assert r.status_code == 413
    assert r.json()["error"]["code"] == "payload_too_large"
    assert fake_engine.conn.calls == []


def test_a_body_at_the_cap_is_not_refused(client: TestClient, fake_engine: FakeEngine) -> None:
    raw = json.dumps(BODY).encode()
    padded = raw + b" " * (MAX_BODY_BYTES - len(raw))
    assert len(padded) == MAX_BODY_BYTES
    h = {"Content-Type": "application/json", **auth(actor="jane")}
    assert client.post(JOBS, content=padded, headers=h).status_code != 413


async def _call(
    app: FastAPI, headers: list[tuple[bytes, bytes]], chunks: list[bytes]
) -> list[dict[str, Any]]:
    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST",
        "scheme": "http", "path": JOBS, "raw_path": JOBS.encode(), "query_string": b"",
        "headers": headers, "client": ("127.0.0.1", 1), "server": ("test", 80),
    }  # fmt: skip
    queue = [
        {"type": "http.request", "body": c, "more_body": i < len(chunks) - 1}
        for i, c in enumerate(chunks)
    ]
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return queue.pop(0) if queue else {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    await app(scope, receive, send)  # type: ignore[arg-type]
    return sent


def test_the_cap_sends_exactly_one_response(app: FastAPI, fake_engine: FakeEngine) -> None:
    with TestClient(app):  # runs the lifespan
        pass
    headers = [
        (b"content-type", b"application/json"),
        (b"authorization", f"Bearer {auth()['Authorization'][7:]}".encode()),
        (b"x-cem-actor", b"jane"),
    ]
    chunk = b" " * 65536
    sent = asyncio.run(_call(app, headers, [chunk] * (MAX_BODY_BYTES // 65536 + 3)))
    starts = [m for m in sent if m["type"] == "http.response.start"]
    assert [m["status"] for m in starts] == [413]
    body = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    assert json.loads(body)["error"]["code"] == "payload_too_large"


def test_413_is_in_the_spec_and_the_status_table(client: TestClient) -> None:
    spec = client.get("/openapi.json").json()
    assert "413" in spec["paths"]["/api/v1/ingest/jobs"]["post"]["responses"]
    assert (
        "413" in spec["paths"]["/api/v1/feeds/{source_system}/{entity}/pause"]["post"]["responses"]
    )


# ---- 422 reports at most 20 fields (I2) --------------------------------------------------------


def test_a_422_lists_at_most_twenty_fields_and_names_only_those(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    body = {**BODY, **{f"unknown_{i:03d}": 1 for i in range(100)}}
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 422
    err = r.json()["error"]
    assert len(err["fields"]) == 20
    assert err["message"].count("extra_forbidden") == 20 and "(and 80 more)" in err["message"]
    assert len(r.text) < 3000


def test_a_422_clips_a_huge_key(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.post(JOBS, json={**BODY, "k" * 5000: 1}, headers=auth(actor="jane"))
    assert r.status_code == 422 and len(r.text) < 1000


# ---- Retry-After on 503 (M5) -------------------------------------------------------------------


def test_503_database_unavailable_and_not_ready_say_when_to_retry(app: FastAPI) -> None:
    from cem.api.deps import get_engine

    err = OperationalError("SELECT 1", {}, Exception("down"))
    app.dependency_overrides[get_engine] = lambda: FakeEngine(error=err)
    with TestClient(app, raise_server_exceptions=False) as c:
        r = c.get("/api/v1/ingest/status", headers=auth())
        assert r.status_code == 503 and r.json()["error"]["code"] == "database_unavailable"
        assert int(r.headers["Retry-After"]) >= 1
        r = c.get("/api/v1/health/ready")
        assert r.status_code == 503 and r.json()["error"]["code"] == "not_ready"
        assert int(r.headers["Retry-After"]) >= 1


def test_503_declares_retry_after_in_the_spec(client: TestClient) -> None:
    spec = client.get("/openapi.json").json()
    for path in ("/api/v1/ingest/status", "/api/v1/health/ready"):
        resp = spec["paths"][path]["get"]["responses"]["503"]
        assert "Retry-After" in resp["headers"], path


# ---- readiness is bounded (I4) -----------------------------------------------------------------


class _HangingConnect:
    async def __aenter__(self) -> Any:
        await asyncio.sleep(60)

    async def __aexit__(self, *exc: object) -> None:
        return None


class _HangingEngine(FakeEngine):
    def connect(self) -> Any:  # type: ignore[override]
        return _HangingConnect()


def test_readiness_gives_up_and_says_not_ready(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cem.api.deps import get_engine
    from cem.api.v1 import health

    monkeypatch.setattr(health, "READY_TIMEOUT_S", 0.1)
    app.dependency_overrides[get_engine] = lambda: _HangingEngine()
    with TestClient(app, raise_server_exceptions=False) as c:
        r = c.get("/api/v1/health/ready")
    assert r.status_code == 503 and r.json()["error"]["code"] == "not_ready"
    assert "Retry-After" in r.headers


# ---- 405 Allow is complete (M10) ---------------------------------------------------------------


def test_405_allow_lists_every_method_of_the_path(client: TestClient) -> None:
    r = client.delete(JOBS, headers=auth(actor="jane"))
    assert r.status_code == 405 and r.json()["error"]["code"] == "method_not_allowed"
    assert [m.strip() for m in r.headers["Allow"].split(",")] == ["GET", "POST"]
    r = client.delete("/api/v1/ingest/jobs/5", headers=auth(actor="jane"))
    assert r.status_code == 405 and r.headers["Allow"] == "GET"


# ---- ids in messages are clipped (M7) / priority wording (M8) ----------------------------------


def test_a_huge_job_id_is_not_echoed_in_full(client: TestClient, fake_engine: FakeEngine) -> None:
    huge = "9" * 4000
    for path in (f"{JOBS}/{huge}", f"{JOBS}/{huge}/parity", f"{JOBS}/{huge}/controls"):
        r = client.get(path, headers=auth())
        assert r.status_code == 404, path
        assert len(r.json()["error"]["message"]) < 200, path
    r = client.get(f"/api/v1/ingest/parity/{huge}", headers=auth())
    assert r.status_code == 404 and len(r.json()["error"]["message"]) < 200


def test_the_error_message_doc_does_not_claim_input_is_never_echoed(client: TestClient) -> None:
    spec = client.get("/openapi.json").json()
    text = spec["components"]["schemas"]["ErrorBody"]["properties"]["message"]["description"]
    assert "Never echoes request input" not in text


def test_the_priority_cap_is_documented_as_a_refusal_not_a_clamp(client: TestClient) -> None:
    spec = client.get("/openapi.json").json()
    text = spec["components"]["schemas"]["JobCreate"]["properties"]["priority"]["description"]
    assert "refused" in text and "422" in text


def test_400_bad_request_is_documented(client: TestClient) -> None:
    spec = client.get("/openapi.json").json()
    text = spec["paths"]["/api/v1/ingest/status"]["get"]["responses"]["400"]["description"]
    assert "bad_request" in text


# ---- the spec records what the lint cannot know (M11) ------------------------------------------


def test_the_spec_marks_public_health_retryable_posts_and_live_bare_arrays(
    client: TestClient,
) -> None:
    paths = client.get("/openapi.json").json()["paths"]
    for path in ("/api/v1/health/live", "/api/v1/health/ready"):
        assert paths[path]["get"]["security"] == [], path
    posts = [
        (path, op)
        for path, item in paths.items()
        for method, op in item.items()
        if method == "post"
    ]
    assert len(posts) == 7  # six writes and the read-only agent question
    for path, op in posts:
        assert len(op.get("x-idempotent", "")) > 20, path
    assert "job" in paths["/api/v1/ingest/jobs"]["post"]["x-idempotent"].lower()
    for path in ("/api/v1/customers/lookup", "/api/v1/feeds/health", "/api/v1/feeds/late"):
        assert paths[path]["get"]["x-lint-ignore"]["bare-array"], path


@pytest.mark.parametrize("digits", ["9" * 30, "9" * 5000, "0" * 5000 + "2000000"])
def test_a_huge_declared_length_is_413_not_a_500(
    app: FastAPI, fake_engine: FakeEngine, digits: str
) -> None:
    with TestClient(app):
        pass
    headers = [(b"content-type", b"application/json"), (b"content-length", digits.encode())]
    sent = asyncio.run(_call(app, headers, [b"{}"]))
    assert [m["status"] for m in sent if m["type"] == "http.response.start"] == [413]


def test_a_declared_length_at_the_cap_is_not_refused_and_zeros_do_not_count() -> None:
    from cem.api.body_limit import _declares_more_than

    assert not _declares_more_than(str(MAX_BODY_BYTES), MAX_BODY_BYTES)
    assert _declares_more_than(str(MAX_BODY_BYTES + 1), MAX_BODY_BYTES)
    assert not _declares_more_than("000" + str(MAX_BODY_BYTES), MAX_BODY_BYTES)
    assert not _declares_more_than("", MAX_BODY_BYTES) and not _declares_more_than("-1", 5)


class _StubbornConnect:
    """A connection that swallows the cancel for ``hold_s`` (the driver's cancel and drain of a
    silent socket), as a black-holed database does."""

    calls = 0
    hold_s = 1.0

    async def __aenter__(self) -> Any:
        type(self).calls += 1
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await asyncio.sleep(self.hold_s)
            raise

    async def __aexit__(self, *exc: object) -> None:
        return None


class _StubbornEngine(FakeEngine):
    def connect(self) -> Any:  # type: ignore[override]
        return _StubbornConnect()


def test_readiness_answers_at_the_bound_while_the_cancel_is_swallowed_and_takes_one_connection(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    import time

    from cem.api.deps import get_engine
    from cem.api.v1 import health

    _StubbornConnect.calls = 0
    monkeypatch.setattr(health, "READY_TIMEOUT_S", 0.1)
    app.dependency_overrides[get_engine] = lambda: _StubbornEngine()
    with TestClient(app, raise_server_exceptions=False) as c:
        started = time.monotonic()
        r = c.get("/api/v1/health/ready")
        assert r.status_code == 503 and time.monotonic() - started < 0.6  # not 0.1 + 1.0
        started = time.monotonic()
        r = c.get("/api/v1/health/ready")  # the first check is still draining
        assert r.status_code == 503 and time.monotonic() - started < 0.3
        assert r.json()["error"]["code"] == "not_ready" and "Retry-After" in r.headers
        assert _StubbornConnect.calls == 1  # no second connection while one is stuck
        time.sleep(1.2)  # the drain ended: the next probe checks again
        assert c.get("/api/v1/health/ready").status_code == 503
        assert _StubbornConnect.calls == 2


async def test_a_cancelled_probe_does_not_cancel_the_check_other_probes_wait_for(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from cem.api.v1 import health

    class Conn:
        async def execute(self, *_: Any) -> None:
            await asyncio.sleep(0.3)

        async def invalidate(self) -> None: ...

    class Connect:
        async def __aenter__(self) -> Conn:
            return Conn()

        async def __aexit__(self, *exc: object) -> None:
            return None

    engine = SimpleNamespace(connect=lambda: Connect())
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace()))
    monkeypatch.setattr(health, "READY_TIMEOUT_S", 2.0)
    first = asyncio.create_task(health.ready(engine, request))  # type: ignore[arg-type]
    await asyncio.sleep(0.05)
    second = asyncio.create_task(health.ready(engine, request))  # type: ignore[arg-type]
    await asyncio.sleep(0.05)
    first.cancel()
    assert (await second).status == "ok"  # the healthy check ran to its end


async def test_a_second_cancel_is_not_sent_while_the_check_drains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from cem.api.v1 import health

    cancels = 0

    class Connect:
        async def __aenter__(self) -> Any:
            nonlocal cancels
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                cancels += 1
                try:
                    await asyncio.sleep(0.5)
                except asyncio.CancelledError:
                    cancels += 1
                raise

        async def __aexit__(self, *exc: object) -> None:
            return None

    engine = SimpleNamespace(connect=lambda: Connect())
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace()))
    monkeypatch.setattr(health, "READY_TIMEOUT_S", 0.2)
    probes = [asyncio.create_task(health.ready(engine, request)) for _ in range(3)]  # type: ignore[arg-type]
    await asyncio.sleep(0.05)
    results = await asyncio.gather(*probes, return_exceptions=True)
    assert all(type(r).__name__ == "ApiError" for r in results)
    await asyncio.wait({request.app.state.ready_task}, timeout=3)
    assert cancels == 1  # one cancel at the deadline, none while it drained
