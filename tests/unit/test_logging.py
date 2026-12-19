"""Logging behaviour: error fields, redaction backstop, the wide request event, audit events."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest
import structlog
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from cem.api.deps import get_engine
from cem.api.middleware import RequestContextMiddleware, classify_status
from cem.config import ApiKey, Settings
from cem.logging import (
    configure_logging,
    error_fields,
    redact_processor,
    safe_exception_fields,
    sensitive_key,
)
from tests.conftest import APP_KEY, OTHER_KEY, FakeEngine, LogCapture, auth

Capture = Callable[..., LogCapture]


def _completed(cap: LogCapture) -> dict[str, Any]:
    events = cap.named("request_completed")
    assert len(events) == 1, events
    return events[0]


# ---- error_fields -----------------------------------------------------------------------------


def test_error_fields_are_value_free_and_walk_the_cause_chain() -> None:
    try:
        try:
            raise KeyError("password=hunter2")
        except KeyError as inner:
            raise RuntimeError("token=abc123") from inner
    except RuntimeError as exc:
        fields = error_fields(exc)
    assert fields["error_type"] == "RuntimeError"
    assert fields["root_error_type"] == "KeyError"
    assert fields["error_code"] == "RuntimeError"
    causes = fields["causes"]
    assert isinstance(causes, list) and [c["type"] for c in causes] == ["KeyError"]
    assert "hunter2" not in repr(fields) and "abc123" not in repr(fields)
    assert all(f.count(":") >= 2 for f in fields["frames"])  # type: ignore[attr-defined]


def test_error_fields_caps_causes_keeping_first_and_root() -> None:
    exc: BaseException = ValueError("root")
    for i in range(8):
        wrapper = type(f"Wrap{i}", (Exception,), {})()
        wrapper.__cause__ = exc
        exc = wrapper
    fields = error_fields(exc)
    types = [c["type"] for c in fields["causes"]]  # type: ignore[attr-defined]
    assert len(types) == 5
    assert types[0] == "Wrap6" and types[-1] == "ValueError"
    assert fields["root_error_type"] == "ValueError"


def test_error_fields_codes() -> None:
    from starlette.exceptions import HTTPException

    from cem.ingestion.errors import JobNotFoundError

    assert error_fields(JobNotFoundError("x"))["error_code"] == "job_not_found"
    assert error_fields(HTTPException(418))["error_code"] == "418"
    assert error_fields(ValueError("x"), error_code="given")["error_code"] == "given"

    class Orig(Exception):
        sqlstate = "40001"

    boom = OperationalError("SELECT secret", {"p": "x"}, Orig("refused"))
    fields = error_fields(boom)
    assert fields["error_code"] == "40001"
    assert "SELECT" not in repr(fields)


# ---- redaction backstop -----------------------------------------------------------------------


@pytest.mark.parametrize(
    "key",
    [
        "token",
        "secret",
        "password",
        "authorization",
        "api_key",
        "api_keys",
        "cookie",
        "database_url",
    ],
)
def test_secretish_keys_are_redacted(key: str) -> None:
    out = redact_processor(None, "info", {"event": "x", key: "value", "nested": {key: "v"}})
    assert out[key] == "[REDACTED]"
    assert out["nested"][key] == "[REDACTED]"


@pytest.mark.parametrize(
    "key", ["span_id", "token_id", "api_key_id", "error_code", "status_code", "scope", "app"]
)
def test_exempt_identifiers_survive(key: str) -> None:
    assert not sensitive_key((key,))
    assert redact_processor(None, "info", {key: "v"})[key] == "v"


def test_secret_shaped_values_are_masked_under_any_key() -> None:
    out = redact_processor(
        None,
        "info",
        {
            "a": "dashboards:operate:abcdefghijklmnop1234",
            "b": "got Bearer abcdefghijklmnop failure",
            "c": "postgresql://user:pw@host/db?sslmode=x",
            "d": ["ok", "x:read:0123456789abcdef"],
        },
    )
    assert "abcdefghijklmnop" not in repr(out)
    assert "pw" not in out["c"] and "sslmode" not in out["c"]
    assert out["d"][0] == "ok"


def test_url_userinfo_is_stripped_anywhere_in_a_string() -> None:
    out = redact_processor(
        None,
        "info",
        {
            "a": "could not connect to postgresql+psycopg://cem:HUNTER2@db:5432/cem: refused",
            "b": "tried https://bob:s3cret@x.example/a?token=1 then ftp://u@h/x",
            "c": ["see (redis://:pw0rd@cache:6379/0)"],
            "d": "no userinfo here: https://x.example/a@b",
        },
    )
    flat = repr(out)
    for secret in ("HUNTER2", "s3cret", "pw0rd", "//cem:", "bob", "u@h"):
        assert secret not in flat, secret
    assert "db:5432/cem" in out["a"] and "x.example/a" in out["b"]  # the rest of the text stays
    assert out["d"] == "no userinfo here: https://x.example/a@b"  # '@' in a path is not userinfo


@pytest.mark.parametrize(
    ("raw", "secrets"),
    [
        ("postgresql://cem:se#cret@db/cem", ("se#cret", "cret", "cem:")),
        ("postgresql://cem:se?cret@db/cem", ("se?cret", "cret", "cem:")),
        ("postgresql://cem:se/cr@db/cem", ("se/cr", "cr@", "cem:")),
        ("x postgresql://cem:se/cr@db/cem", ("se/cr", "cr@", "cem:")),
        ("x postgresql://cem:p@ss@db/cem", ("p@ss", "ss@", "cem:")),
        ("url_postgresql://u:pw@h", ("pw", "u:")),
    ],
)
def test_url_userinfo_with_delimiters_in_the_password_loses_user_and_password(
    raw: str, secrets: tuple[str, ...]
) -> None:
    out = redact_processor(None, "info", {"msg": raw, "nested": [raw]})
    for value in (out["msg"], out["nested"][0]):
        for secret in secrets:
            assert secret not in value, (raw, value)
        assert "db" in value or "@h" not in value
    assert "@" not in out["msg"]


def test_sensitive_key_is_memoised_on_the_path() -> None:
    sensitive_key.cache_clear()
    for _ in range(5):
        assert sensitive_key(("nested", "api_key")) and not sensitive_key(("status_code",))
    info = sensitive_key.cache_info()
    assert (info.misses, info.hits) == (2, 8)


def test_redaction_fails_closed() -> None:
    class Evil(dict):  # type: ignore[type-arg]
        def items(self) -> Any:
            raise RuntimeError("boom")

    out = redact_processor(None, "info", {"event": "x", "level": "info", "v": Evil(a=1)})
    assert out["redaction_failed"] is True and "v" not in out


def test_redaction_failure_line_keeps_only_strictly_safe_correlation_fields() -> None:
    class Evil(dict):  # type: ignore[type-arg]
        def items(self) -> Any:
            raise RuntimeError("boom")

    event = {
        "event": "x",
        "level": "error",
        "request_id": "req-1.a_B",
        "audit_event_id": "0123456789abcdef0123456789abcdef",
        "timestamp": "2026-07-01T10:20:30.123456Z",
        "v": Evil(a=1),
    }
    out = redact_processor(None, "info", event)
    assert out["redaction_failed"] is True and "v" not in out
    assert out["request_id"] == "req-1.a_B"
    assert out["audit_event_id"] == "0123456789abcdef0123456789abcdef"
    assert out["timestamp"] == "2026-07-01T10:20:30.123456Z"
    # Anything that is not a short, plain str is left out: this path never redacts, so it must
    # not let a value through that could carry a secret.
    for bad in ("has space", "tok:pw@host", "x" * 65, "", 5, None, ["a"]):
        out = redact_processor(None, "info", {**event, "request_id": bad, "audit_event_id": bad})
        assert "request_id" not in out and "audit_event_id" not in out, bad
    out = redact_processor(None, "info", {**event, "timestamp": "x" * 41})
    assert "timestamp" not in out
    out = redact_processor(None, "info", {**event, "timestamp": "2026 07"})
    assert "timestamp" not in out
    out = redact_processor(None, "info", {"event": "x", "v": Evil(a=1)})
    assert set(out) == {"event", "redaction_failed", "level"}


@pytest.mark.parametrize("key", ["auth_status", "session_status", "token_status", "status"])
def test_status_keys_are_not_mistaken_for_secrets(key: str) -> None:
    assert not sensitive_key((key,))
    assert redact_processor(None, "info", {key: "ok"})[key] == "ok"


@pytest.mark.parametrize(
    ("key", "sensitive"),
    [
        ("tax_ids", True),
        ("api_keys", True),
        ("credentials", True),
        ("tokens", True),
        ("account_numbers", True),
        ("scopes", False),
        ("scope", False),
        ("token_ids", False),
        ("ids", False),
    ],
)
def test_plural_key_handling_is_unchanged(key: str, sensitive: bool) -> None:
    assert sensitive_key((key,)) is sensitive


def test_datetimes_and_dates_are_logged_as_iso_8601(log_capture: Capture) -> None:
    cap = log_capture("INFO")
    log = structlog.get_logger("cem.t")
    log.info(
        "job_retry",
        not_before=datetime(2026, 7, 1, 10, 0, 5, 250000, tzinfo=timezone(timedelta(hours=2))),
        naive=datetime(2026, 7, 1, 10, 0, 5),
        day=date(2026, 7, 1),
        nested={"at": [datetime(2026, 7, 1, tzinfo=UTC)]},
    )
    (event,) = cap.named("job_retry")
    assert event["not_before"] == "2026-07-01T08:00:05.250000Z"
    assert event["naive"] == "2026-07-01T10:00:05"
    assert event["day"] == "2026-07-01"
    assert event["nested"] == {"at": ["2026-07-01T00:00:00Z"]}


def test_a_datetime_that_cannot_be_moved_to_utc_keeps_its_own_offset() -> None:
    late = datetime(9999, 12, 31, 23, 0, tzinfo=timezone(-timedelta(hours=5)))
    out = redact_processor(None, "info", {"event": "x", "t": late})
    assert out["t"] == late.isoformat()


def test_a_tzinfo_that_cannot_give_its_offset_does_not_fail_the_whole_event() -> None:
    from datetime import tzinfo

    class Broken(tzinfo):
        def utcoffset(self, dt: datetime | None) -> timedelta:
            raise RuntimeError("no offset")

        def dst(self, dt: datetime | None) -> timedelta | None:
            return None

        def tzname(self, dt: datetime | None) -> str | None:
            return None

    class NoOffset(tzinfo):  # a tzinfo that says "naive": utcoffset() is None
        def utcoffset(self, dt: datetime | None) -> timedelta | None:
            return None

        def dst(self, dt: datetime | None) -> timedelta | None:
            return None

    out = redact_processor(
        None,
        "info",
        {
            "event": "x",
            "bad": datetime(2026, 1, 1, tzinfo=Broken()),
            "n": datetime(2026, 1, 2, tzinfo=NoOffset()),
        },
    )
    assert "redaction_failed" not in out
    assert out["bad"] == "[TRUNCATED]"
    assert out["n"] == "2026-01-02T00:00:00"  # aware means utcoffset() is not None


def test_a_jwt_shaped_id_is_not_kept_on_the_redaction_failure_line() -> None:
    class Evil(dict):  # type: ignore[type-arg]
        def items(self) -> Any:
            raise RuntimeError("boom")

    for bad in ("eyJhbGciOiJIUzI1NiJ9", "req-eyJabc", "xeyJ"):
        out = redact_processor(None, "info", {"event": "x", "request_id": bad, "v": Evil(a=1)})
        assert out["redaction_failed"] is True and "request_id" not in out, bad
    out = redact_processor(None, "info", {"event": "x", "request_id": "ey-J", "v": Evil(a=1)})
    assert out["request_id"] == "ey-J"


def _boom() -> BaseException:
    try:
        try:
            raise KeyError("k")
        except KeyError as inner:
            raise RuntimeError("r") from inner
    except RuntimeError as exc:
        return exc
    raise AssertionError  # pragma: no cover


def test_safe_exception_fields_reuses_fields_the_caller_already_computed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import cem.logging as mod

    exc = _boom()
    event: dict[str, Any] = {"event": "e", **error_fields(exc), "exc_info": exc}
    calls: list[BaseException] = []
    real = mod._frames
    monkeypatch.setattr(mod, "_frames", lambda e: calls.append(e) or real(e))
    out = safe_exception_fields(None, "error", dict(event))
    assert calls == []  # no second traceback walk
    assert "exc_info" not in out
    assert {k: v for k, v in out.items() if k != "exc_info"} == {
        k: v for k, v in event.items() if k != "exc_info"
    }


def test_safe_exception_fields_fills_what_is_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    import cem.logging as mod

    exc = _boom()
    full = error_fields(exc)
    out = safe_exception_fields(None, "error", {"event": "e", "exc_info": exc})
    assert {k: out[k] for k in full} == full
    # Only the missing piece is computed: frames given, causes absent -> just the causes' frames.
    calls: list[BaseException] = []
    real = mod._frames
    monkeypatch.setattr(mod, "_frames", lambda e: calls.append(e) or real(e))
    partial = {k: v for k, v in full.items() if k in ("error_type", "frames")}
    out = safe_exception_fields(None, "error", {"event": "e", **partial, "exc_info": exc})
    assert out["causes"] == full["causes"] and out["error_code"] == full["error_code"]
    assert out["root_error_type"] == "KeyError"
    assert calls == [exc.__cause__]  # the caller's own frames are not recomputed
    # A caller-supplied value always wins.
    out = safe_exception_fields(
        None, "error", {"event": "e", "error_code": "mine", "exc_info": exc}
    )
    assert out["error_code"] == "mine"


# ---- configuration ----------------------------------------------------------------------------


def test_every_event_carries_deploy_context_and_configure_is_idempotent(
    log_capture: Capture,
) -> None:
    log_capture("INFO")
    cap = log_capture("INFO", service="cem-worker")
    structlog.get_logger("cem.t").info("hello")
    logging.getLogger("cem.stdlib").warning("from stdlib")
    assert len(cap.events) == 2  # one handler, not two
    for e in cap.events:
        assert e["service"] == "cem-worker"
        assert e["version"] == "0.0-test" and e["environment"] == "test"
        assert ":" in e["instance"]


def test_instance_override_and_uvicorn_access_is_disabled() -> None:
    import io
    import json

    buf = io.StringIO()
    configure_logging(
        "DEBUG", True, service="cem-cli", version="1", environment="e", instance="box:1", stream=buf
    )
    assert logging.getLogger("uvicorn.access").disabled is True
    logging.getLogger("uvicorn.access").info("GET /x?key=canary")
    structlog.get_logger("cem.t").info("m")
    events = [json.loads(line) for line in buf.getvalue().splitlines()]
    assert [e["message"] for e in events] == ["m"] and events[0]["instance"] == "box:1"


def test_levels_root_warning_app_at_configured_level(log_capture: Capture) -> None:
    cap = log_capture("DEBUG")
    assert logging.getLogger().level == logging.WARNING
    assert logging.getLogger("cem").level == logging.DEBUG
    logging.getLogger("sqlalchemy.engine").info("SELECT secret")
    logging.getLogger("some.thirdparty").info("chatty")
    structlog.get_logger("cem.x").debug("mine")
    assert [e["message"] for e in cap.events] == ["mine"]
    assert logging.raiseExceptions is False


def test_log_level_is_validated_and_case_insensitive() -> None:
    from pydantic import ValidationError

    from cem.config import describe_config_error

    assert Settings(_env_file=None, log_level="debug").log_level == "DEBUG"  # type: ignore[call-arg]
    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None, log_level="LOUD")  # type: ignore[call-arg]
    lines = describe_config_error(info.value)
    assert lines and lines[0].startswith("CEM_LOG_LEVEL:") and "LOUD" not in lines[0]


def test_secrets_are_not_in_repr() -> None:
    s = Settings(_env_file=None, api_keys="dash:operate:aaaaaaaaaaaaaaaa")  # type: ignore[call-arg]
    assert "aaaaaaaaaaaaaaaa" not in repr(s.api_key_entries["dash"])
    assert "cem:cem@" not in repr(s) and "cem:cem@" not in str(s.database_url)
    assert ApiKey("a", "s" * 20, "read").secret == "s" * 20


# ---- the wide request event -------------------------------------------------------------------


def test_success_event_fields(
    client: TestClient, fake_engine: FakeEngine, log_capture: Capture
) -> None:
    cap = log_capture("INFO")
    client.get("/api/v1/customers/lookup", params={"key": "CANARY-QS"}, headers=auth(OTHER_KEY))
    e = _completed(cap)
    assert e["level"] == "info" and e["outcome"] == "success"
    assert e["method"] == "GET" and e["status_code"] == 200
    assert e["route"] == "/api/v1/customers/lookup"
    assert e["app"] == "cost-form" and e["scope"] == "read"
    assert isinstance(e["duration_ms"], float) and e["request_id"]
    assert "status" not in e and "CANARY-QS" not in cap.text


def test_route_is_the_full_template_and_ids_are_enriched(
    client: TestClient, fake_engine: FakeEngine, log_capture: Capture
) -> None:
    cap = log_capture("INFO")
    r = client.get("/api/v1/ingest/jobs/42", headers=auth())
    assert r.status_code == 404
    e = _completed(cap)
    assert e["route"] == "/api/v1/ingest/jobs/{job_id}"
    assert e["job_id"] == "42" and e["error_code"] == "job_not_found"
    assert e["outcome"] == "client_error" and e["level"] == "info"  # a returned 4xx is not ERROR


def test_unmatched_route_and_unauthenticated_outcome(
    client: TestClient, log_capture: Capture
) -> None:
    cap = log_capture("INFO")
    # A distinctive path segment: a bare "123" can appear in a random request id or a duration.
    nope = client.get("/nope/PATHCANARY-77?secret=1", headers={"X-Request-ID": "fixed-req-abc"})
    assert nope.status_code == 404
    e = _completed(cap)
    assert (
        e["route"] == "unmatched" and "PATHCANARY-77" not in cap.text and "secret=1" not in cap.text
    )
    cap = log_capture("INFO")
    assert client.get("/api/v1/customers/lookup").status_code == 401
    e = _completed(cap)
    assert e["outcome"] == "denied" and e["error_code"] == "unauthorized"


def test_every_documented_route_logs_its_full_template(
    app: FastAPI, client: TestClient, log_capture: Capture
) -> None:
    cap = log_capture("DEBUG")
    paths = [(m, p) for p, item in app.openapi()["paths"].items() for m in item]
    assert len(paths) > 10
    for method, path in paths:
        concrete = path
        for name in ("job_id", "parity_id", "source_system", "entity"):
            concrete = concrete.replace("{" + name + "}", "1" if name.endswith("_id") else "x")
        client.request(method.upper(), concrete)  # unauthenticated: the route is still matched
    logged = [(e["method"], e["route"]) for e in cap.named("request_completed")]
    assert logged == [(m.upper(), p) for m, p in paths]


def test_probes_are_debug_and_the_quiet_prefix_is_exact(
    client: TestClient, log_capture: Capture
) -> None:
    cap = log_capture("DEBUG")
    client.get("/api/v1/health/live")
    client.get("/api/v1/healthz")
    live, healthz = cap.named("request_completed")
    assert live["level"] == "debug" and live["route"] == "/api/v1/health/live"
    assert healthz["level"] == "info" and healthz["route"] == "unmatched"
    cap = log_capture("INFO")
    client.get("/api/v1/health/live")
    assert cap.named("request_completed") == []


def test_unhandled_500_has_request_id_header_and_one_error_line(
    app: FastAPI, client: TestClient, log_capture: Capture
) -> None:
    cap = log_capture("DEBUG")

    @app.get("/_test/explode")
    async def explode() -> None:
        raise RuntimeError("secret internals")

    r = client.get("/_test/explode")
    assert r.status_code == 500 and r.json()["error"]["code"] == "internal_error"
    assert r.json()["error"]["request_id"] == r.headers["X-Request-ID"]
    errors = [e for e in cap.events if e["level"] == "error"]
    assert len(errors) == 1 and errors[0]["request_id"] == r.headers["X-Request-ID"]
    assert errors[0]["route"] == "/_test/explode" and errors[0]["outcome"] == "failure"
    assert errors[0]["error_code"] == "internal_error"
    assert "Exception in ASGI application" not in cap.text and "secret internals" not in cap.text


def test_database_error_is_one_event_without_sql(
    app: FastAPI, client: TestClient, log_capture: Capture
) -> None:
    cap = log_capture("INFO")
    boom = OperationalError("SELECT 1 /*SECRET*/", {"k": "SECRET"}, Exception("refused"))
    app.dependency_overrides[get_engine] = lambda: FakeEngine(error=boom)
    r = client.get("/api/v1/customers/lookup", params={"key": "x"}, headers=auth())
    assert r.status_code == 503
    assert len(cap.named("request_completed")) == 1
    e = _completed(cap)
    assert e["level"] == "error" and e["error_type"] == "OperationalError"
    assert e["error_code"] == "database_unavailable" and e["db_unavailable"] is True
    assert "SECRET" not in cap.text


def test_a_query_timeout_is_logged_apart_from_an_outage(
    app: FastAPI, client: TestClient, log_capture: Capture
) -> None:
    import psycopg.errors

    cap = log_capture("INFO")
    boom = OperationalError(
        "SELECT 1 /*SECRET*/", {"k": "SECRET"}, psycopg.errors.QueryCanceled("too slow")
    )
    app.dependency_overrides[get_engine] = lambda: FakeEngine(error=boom)
    r = client.get("/api/v1/customers/lookup", params={"key": "x"}, headers=auth())
    assert r.status_code == 503 and r.json()["error"]["code"] == "query_timeout"
    e = _completed(cap)
    assert e["error_code"] == "query_timeout" and e["query_timeout"] is True
    assert e["db_unavailable"] is False and e["dependency_error_code"] == "57014"
    assert "SECRET" not in cap.text


def test_client_disconnect_is_cancelled_not_500(log_capture: Capture) -> None:
    cap = log_capture("INFO")

    async def inner(scope: Any, receive: Any, send: Any) -> None:
        raise asyncio.CancelledError

    mw = RequestContextMiddleware(inner)
    scope = {"type": "http", "method": "GET", "path": "/x", "headers": [], "query_string": b""}

    async def run() -> None:
        async def noop(*_: Any) -> Any:
            return None

        await mw(scope, noop, noop)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(run())
    e = _completed(cap)
    assert e["outcome"] == "cancelled" and e["level"] == "info" and "status_code" not in e


def test_exception_after_the_response_started_is_not_reraised(log_capture: Capture) -> None:
    cap = log_capture("INFO")
    sent: list[dict[str, Any]] = []

    async def inner(scope: Any, receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        raise RuntimeError("mid-stream secret")

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    async def receive() -> dict[str, Any]:
        return {"type": "http.disconnect"}

    scope = {"type": "http", "method": "GET", "path": "/x", "headers": [], "query_string": b""}
    asyncio.run(RequestContextMiddleware(inner)(scope, receive, send))
    assert len(sent) == 1  # no second response start
    e = _completed(cap)
    assert e["status_code"] == 200 and e["error_type"] == "RuntimeError"
    assert "mid-stream secret" not in cap.text


def test_exception_after_the_response_started_is_a_failure_at_error(log_capture: Capture) -> None:
    cap = log_capture("INFO")

    async def inner(scope: Any, receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        raise RuntimeError("mid-stream")

    async def send(message: dict[str, Any]) -> None:
        return None

    async def receive() -> dict[str, Any]:
        return {"type": "http.request"}

    scope = {"type": "http", "method": "GET", "path": "/x", "headers": [], "query_string": b""}
    asyncio.run(RequestContextMiddleware(inner)(scope, receive, send))
    e = _completed(cap)
    assert e["outcome"] == "failure" and e["level"] == "error"
    assert e["status_code"] == 200  # the status that was actually sent


@pytest.mark.parametrize(
    ("status", "outcome"),
    [(200, "success"), (302, "success"), (401, "denied"), (403, "denied"), (402, "declined"),
     (404, "client_error"), (422, "client_error"), (500, "failure"), (503, "failure")],
)  # fmt: skip
def test_classify_status(status: int, outcome: str) -> None:
    assert classify_status(status) == outcome


# ---- audit events -----------------------------------------------------------------------------


def _denials(cap: LogCapture) -> list[dict[str, Any]]:
    return cap.named("auth_denied")


def test_auth_denied_audit_events(app: FastAPI, client: TestClient, log_capture: Capture) -> None:
    from tests.unit.test_api import _add_test_routes

    _add_test_routes(app)
    cap = log_capture("ERROR")  # audit is not subject to the ops level
    client.get("/_test/read")  # no key
    client.get("/_test/read", headers=auth("wrong-key-wrong-key-1", actor="victim@example.com"))
    client.post("/_test/write", headers=auth(OTHER_KEY, actor="victim@example.com"))
    client.post("/_test/write", headers={**auth(APP_KEY), "X-CEM-Actor": b"a\x7fb"})
    client.post("/_test/write", headers=auth(APP_KEY))  # actor header missing
    events = _denials(cap)
    assert [e["reason"] for e in events] == [
        "missing_key",
        "invalid_key",
        "forbidden_scope",
        "bad_actor_header",
        "bad_actor_header",
    ]
    for e in events:
        assert e["category"] == "authentication" and e["outcome"] == "denied"
        assert e["audit"] is True and e["request_id"] and e["audit_event_id"]
    assert [e.get("app") for e in events] == [None, None, "cost-form", "dashboards", "dashboards"]
    for secret in ("wrong-key-wrong-key-1", "victim@example.com", OTHER_KEY, APP_KEY):
        assert secret not in cap.text
    assert cap.named("request_completed") == []  # INFO is below the configured ERROR level
    cap = log_capture("INFO")
    client.get("/_test/read")
    assert _completed(cap)["audit_event_id"] == _denials(cap)[0]["audit_event_id"]


# ---- readiness --------------------------------------------------------------------------------


def test_readiness_logs_only_on_state_change(
    app: FastAPI, client: TestClient, log_capture: Capture
) -> None:
    cap = log_capture("INFO")
    app.dependency_overrides[get_engine] = lambda: FakeEngine(error=OSError("refused"))
    for _ in range(3):
        assert client.get("/api/v1/health/ready").status_code == 503
    app.dependency_overrides[get_engine] = lambda: FakeEngine()
    for _ in range(3):
        assert client.get("/api/v1/health/ready").status_code == 200
    changes = cap.named("readiness_changed")
    assert [c["ready"] for c in changes] == [False, True]
    assert changes[0]["error_type"] == "OSError" and "refused" not in cap.text
