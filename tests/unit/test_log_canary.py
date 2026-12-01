"""Secret canary through a REAL uvicorn server (its own access logger and error path included)."""

from __future__ import annotations

import contextlib
import http.client
import json
import logging
import socket
import threading
import time
from collections.abc import Iterator, Mapping
from typing import Annotated

import pytest
import uvicorn
from fastapi import Depends, FastAPI

from cem.api.auth import Caller, ReadCaller
from cem.config import Settings
from cem.ingestion import service
from cem.ingestion.errors import InvalidJobStateError, JobBusyError
from cem.ingestion.jobs import ControlResult
from cem.main import create_app
from cem.schemas.ingest import JobOut
from tests.unit.fakes import make_job

CANARY_KEY = "canary1-api-key-secret-value"  # the Bearer token (a valid key's secret)
CANARY_ACTOR = "canary2@example.com"  # X-CEM-Actor
CANARY_QUERY = "canary3-query-value"  # ?key=
CANARY_BAD_TOKEN = "canary4-invalid-bearer-token"
CANARY_EXC = "canary5-exception-text"
CANARY_READ_KEY = "canary6-read-only-key-secret"  # a valid read-scope key's secret
CANARY_DB_PASSWORD = "canary7-db-password"  # inside CEM_DATABASE_URL
CANARY_CAUSE = "canary8-cause-text"  # the message of an exception's __cause__
CANARY_BIDI_ACTOR = "canary9-bidi-actor"  # an X-CEM-Actor with a bidi override
CANARY_LONG_ACTOR = "canary10-long-actor"  # an X-CEM-Actor over the length limit
CANARY_BODY = "canary11-body-value"  # inside a POST /ingest/jobs field that fails validation
CANARIES = (
    CANARY_KEY, CANARY_ACTOR, CANARY_QUERY, CANARY_BAD_TOKEN, CANARY_EXC, CANARY_READ_KEY,
    CANARY_DB_PASSWORD, CANARY_CAUSE, CANARY_BIDI_ACTOR, CANARY_LONG_ACTOR, CANARY_BODY,
)  # fmt: skip


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@contextlib.contextmanager
def running_server(database_url: str | None = None) -> Iterator[int]:
    """Started inside the test body (not a fixture) so the stdout handler binds to the test's capture."""
    extra = {"database_url": database_url} if database_url else {}
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        api_keys=f"callerapp:operate:{CANARY_KEY},viewer:read:{CANARY_READ_KEY}",
        log_level="DEBUG",
        **extra,
    )

    def factory() -> FastAPI:
        # The path `uvicorn cem.main:create_app --factory` takes: uvicorn's own logging config has
        # already been applied when the factory runs, and create_app must take it over.
        app = create_app(settings)

        @app.get("/_t/ok")
        async def ok(caller: ReadCaller) -> dict[str, str]:
            return {"app": caller.app}

        @app.get("/_t/boom")
        async def boom(_: Annotated[Caller, Depends(lambda: Caller("x", "y"))]) -> None:
            raise RuntimeError(f"leaks {CANARY_EXC} {CANARY_KEY}")

        @app.get("/_t/chain")
        async def chain(_: Annotated[Caller, Depends(lambda: Caller("x", "y"))]) -> None:
            raise RuntimeError("outer") from ValueError(f"leaks {CANARY_CAUSE}")

        return app

    port = _free_port()
    config = uvicorn.Config(factory, factory=True, host="127.0.0.1", port=port)
    srv = uvicorn.Server(config)
    thread = threading.Thread(target=srv.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not srv.started and time.monotonic() < deadline:
        time.sleep(0.02)
    assert srv.started, "uvicorn did not start"
    # Everything at DEBUG, third parties included: the worst case for leaks.
    for name in ("", "uvicorn", "uvicorn.error", "httpx", "httpcore", "asyncio"):
        logging.getLogger(name).setLevel(logging.DEBUG)
    try:
        yield port
    finally:
        srv.should_exit = True
        thread.join(timeout=10)


BODIES: list[str] = []  # every response body of the test: none may carry a canary


def _call(
    port: int,
    method: str,
    path: str,
    headers: Mapping[str, str | bytes],
    body: bytes | None = None,
) -> tuple[int, dict[str, str]]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request(method, path, body=body, headers=dict(headers))
        resp = conn.getresponse()
        BODIES.append(resp.read().decode("utf-8", "replace"))
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}
    finally:
        conn.close()


def _get(port: int, path: str, headers: dict[str, str]) -> tuple[int, dict[str, str]]:
    return _call(port, "GET", path, headers)


def _post(
    port: int, path: str, headers: Mapping[str, str | bytes], body: bytes | None = None
) -> tuple[int, dict[str, str]]:
    return _call(port, "POST", path, headers, body)


JOB_REFUSED, JOB_BUSY, JOB_FAILS = 6, 7, 8  # see _stub_control_path


def _stub_control_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real ``service.control_job`` (and its audit event) over a database-free store."""
    from contextlib import asynccontextmanager

    from cem.api.v1 import ingest as ingest_routes

    @asynccontextmanager
    async def tx(engine: object, actor: str) -> Iterator[None]:  # type: ignore[misc]
        yield None

    class Store:
        def __init__(self, conn: object) -> None: ...

        async def control(self, job_id: int, action: str, actor: str, **kw: object):  # type: ignore[no-untyped-def]
            # The job id picks the branch of the control audit path.
            if job_id == JOB_REFUSED:
                err = InvalidJobStateError("job is succeeded; it cannot be paused")
                return ControlResult(make_job(job_id=job_id), "refused", err)
            if job_id == JOB_BUSY:
                busy = JobBusyError("job is busy; retry")
                return ControlResult(make_job(job_id=job_id), "refused", busy)
            if job_id == JOB_FAILS:
                raise RuntimeError(f"leaks {CANARY_EXC}")
            return ControlResult(make_job(job_id=job_id), "requested")

    async def job(conn: object, job_id: int, include_actor: bool = False) -> JobOut:
        from datetime import UTC, datetime

        t = datetime(2026, 1, 1, tzinfo=UTC)
        return JobOut(
            job_id=job_id, kind="manual", source_system="sf", entity="a", status="running",
            priority=1, requested_by="x/y", not_before=t, attempts=0, max_attempts=5, created_at=t,
        )  # fmt: skip

    monkeypatch.setattr(service, "transaction", tx)
    monkeypatch.setattr(service, "JobStore", Store)
    monkeypatch.setattr(ingest_routes.repo, "get_job", job)


def test_no_canary_reaches_the_output_and_events_are_complete(
    capfd: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    BODIES.clear()
    _stub_control_path(monkeypatch)
    good = {"Authorization": f"Bearer {CANARY_KEY}", "X-CEM-Actor": CANARY_ACTOR}
    query = f"?key={CANARY_QUERY}"
    with running_server() as server:
        ok_status, ok_headers = _get(server, f"/_t/ok{query}", good)
        boom_status, boom_headers = _get(server, f"/_t/boom{query}", good)
        bad_status, _ = _get(
            server,
            f"/api/v1/customers/lookup{query}",
            {"Authorization": f"Bearer {CANARY_BAD_TOKEN}", "X-CEM-Actor": CANARY_ACTOR},
        )
        chain_status, _ = _get(server, f"/_t/chain{query}", good)
        # The pause route: a read key is refused (403) before anything runs; an operate key reaches
        # the real control audit path. Both carry the actor canary.
        read_pause, _ = _post(
            server,
            "/api/v1/ingest/jobs/5/pause",
            {"Authorization": f"Bearer {CANARY_READ_KEY}", "X-CEM-Actor": CANARY_ACTOR},
        )
        operate_pause, pause_headers = _post(server, "/api/v1/ingest/jobs/5/pause", good)
        # The controls history needs the operate scope too (read key: 403).
        read_controls, _ = _get(
            server,
            "/api/v1/ingest/jobs/5/controls",
            {"Authorization": f"Bearer {CANARY_READ_KEY}", "X-CEM-Actor": CANARY_ACTOR},
        )
    assert (ok_status, boom_status, bad_status, chain_status) == (200, 500, 401, 500)
    assert (read_pause, operate_pause, read_controls) == (403, 200, 403)

    captured = capfd.readouterr()
    output = captured.out + captured.err
    for canary in CANARIES:
        assert canary not in output, canary
        assert all(canary not in body for body in BODIES), canary  # responses are clean too
    assert "HTTP/1.1" not in output  # uvicorn's access line (client address, raw path) is off
    assert "Exception in ASGI application" not in output

    events = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    completed = {e["route"]: e for e in events if e.get("message") == "request_completed"}
    ok = completed["/_t/ok"]
    assert ok["status_code"] == 200 and ok["outcome"] == "success" and ok["app"] == "callerapp"
    assert ok["request_id"] == ok_headers["x-request-id"] and "duration_ms" in ok
    boom = completed["/_t/boom"]
    assert boom["status_code"] == 500 and boom["outcome"] == "failure"
    assert boom["request_id"] == boom_headers["x-request-id"]
    assert boom["error_type"] == "RuntimeError"
    denied = completed["/api/v1/customers/lookup"]
    assert denied["status_code"] == 401 and denied["outcome"] == "denied"

    errors = [e for e in events if e["level"] == "error"]
    assert {e["request_id"] for e in errors} == {
        boom["request_id"],
        completed["/_t/chain"]["request_id"],
    }
    assert completed["/_t/chain"]["root_error_type"] == "ValueError"
    # The control audit event: no actor, linked to the request's wide event.
    (control,) = [e for e in events if e.get("message") == "job_control"]
    assert control["audit"] is True and control["outcome"] == "success"
    assert control["request_id"] == pause_headers["x-request-id"] and "actor" not in control
    pause_done = completed["/api/v1/ingest/jobs/{job_id}/pause"]
    assert pause_done["audit_event_id"] == control["audit_event_id"]
    audit = [e for e in events if e.get("message") == "auth_denied"]
    assert [a["reason"] for a in audit] == ["invalid_key", "forbidden_scope", "forbidden_scope"]
    for e in events:
        assert e["service"] == "cem-api" and e["environment"] == "dev"
        if e.get("message") in {"request_completed", "auth_denied"}:
            assert e["request_id"], e


def test_an_unreachable_database_leaks_neither_the_password_nor_the_url(
    capfd: pytest.CaptureFixture[str],
) -> None:
    """A real connection attempt (nothing listens on port 1) with a password canary in the URL: the
    503 body and every log line stay free of it, with every logger at DEBUG."""
    BODIES.clear()
    url = f"postgresql+psycopg://cem:{CANARY_DB_PASSWORD}@127.0.0.1:1/cem"
    good = {"Authorization": f"Bearer {CANARY_KEY}", "X-CEM-Actor": CANARY_ACTOR}
    with running_server(url) as server:
        status, _ = _get(server, "/api/v1/ingest/status", good)
    assert status == 503
    captured = capfd.readouterr()
    output = captured.out + captured.err
    for canary in CANARIES:
        assert canary not in output, canary
        assert all(canary not in body for body in BODIES), canary
    events = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    done = [e for e in events if e.get("message") == "request_completed"]
    assert done and done[-1]["error_code"] and done[-1]["db_unavailable"] is True


def test_control_audit_branches_actor_errors_and_body_canary_leak_nothing(
    capfd: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The control audit's refused / job_busy / failure branches, every actor refusal and a 422 on a
    request-body field, through the real server: the right status and body each time, and no canary
    in a log line or a response body."""
    BODIES.clear()
    _stub_control_path(monkeypatch)
    key = {"Authorization": f"Bearer {CANARY_KEY}"}
    good = {**key, "X-CEM-Actor": CANARY_ACTOR}
    pause = "/api/v1/ingest/jobs/{}/pause"

    def last_body() -> dict[str, dict[str, object]]:
        return json.loads(BODIES[-1])  # type: ignore[no-any-return]

    with running_server() as server:
        refused, _ = _post(server, pause.format(JOB_REFUSED), good)
        refused_body = last_body()
        busy, busy_headers = _post(server, pause.format(JOB_BUSY), good)
        busy_body = last_body()
        failed, _ = _post(server, pause.format(JOB_FAILS), good)
        bidi, _ = _post(
            server, pause.format(5), {**key, "X-CEM-Actor": (CANARY_BIDI_ACTOR + "\u202e").encode()}
        )
        bidi_body = last_body()
        long_, _ = _post(
            server, pause.format(5), {**key, "X-CEM-Actor": CANARY_LONG_ACTOR + "x" * 300}
        )
        long_body = last_body()
        bad_utf8, _ = _post(server, pause.format(5), {**key, "X-CEM-Actor": b"\xff\xfe-bad-utf8"})
        bad_utf8_body = last_body()
        no_actor, _ = _post(server, pause.format(5), key)
        no_actor_body = last_body()
        invalid_body, _ = _post(
            server,
            "/api/v1/ingest/jobs",
            {**good, "Content-Type": "application/json"},
            json.dumps(
                {"kind": CANARY_BODY, "source_system": "sf", "entity": "a", "priority": CANARY_BODY}
            ).encode(),
        )
        invalid = last_body()

    assert (refused, busy, failed) == (409, 409, 500)
    assert refused_body["error"]["code"] == "invalid_job_state"
    assert busy_body["error"]["code"] == "job_busy"
    assert busy_headers["retry-after"] == "5"
    assert (bidi, long_, bad_utf8, no_actor) == (400, 400, 400, 400)
    assert bidi_body["error"]["code"] == "invalid_actor"
    assert long_body["error"]["code"] == "invalid_actor"
    assert bad_utf8_body["error"]["code"] == "invalid_actor"
    assert no_actor_body["error"]["code"] == "actor_required"
    assert invalid_body == 422 and invalid["error"]["code"] == "validation_error"
    assert invalid["error"]["fields"] == ["body.kind", "body.priority"]

    captured = capfd.readouterr()
    output = captured.out + captured.err
    for canary in CANARIES:
        assert canary not in output, canary
        assert all(canary not in body for body in BODIES), canary
    assert "\u202e" not in output

    events = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    controls = [e for e in events if e.get("message") == "job_control"]
    assert [(c["job_id"], c["outcome"]) for c in controls] == [
        (JOB_REFUSED, "client_error"),
        (JOB_BUSY, "client_error"),
        (JOB_FAILS, "failure"),
    ]
    assert controls[0]["error_code"] == "invalid_job_state"
    assert controls[1]["error_code"] == "job_busy"
    assert controls[2]["error_type"] == "RuntimeError"
    assert all("actor" not in c for c in controls)
    denied = [e for e in events if e.get("message") == "auth_denied"]
    assert [d["reason"] for d in denied] == ["bad_actor_header"] * 4
