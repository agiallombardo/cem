"""API behaviour with no database: auth, actor rules, health, error shape, set_config seam."""

from __future__ import annotations

from collections.abc import Callable
from typing import Annotated

import psycopg.errors
import pytest
import structlog
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.exc import IntegrityError, OperationalError

from cem.api.auth import Caller, ReadCaller, WriteCaller
from cem.db.transaction import SESSION_SETTINGS_TIMEOUT_SQL
from tests.conftest import APP_KEY, OTHER_KEY, FakeEngine, LogCapture, auth

LOOKUP = "/api/v1/customers/lookup"
#: POST routes that only read (the question travels in the body): a read key may call them.
READ_ONLY_POSTS = {"/api/v1/agent/ask"}

ROW = {
    "customer_id": 7,
    "customer_name": "Acme",
    "lifecycle_status": "active",
    "source_system": "salesforce",
    "entity_kind": "account",
    "source_key": "0015000000ABCDEFAA",
    "source_name": "Acme Inc",
    "source_status": "Active",
    "norm_status": "active",
    "is_live": True,
    "link_is_current": True,
    "source_url": None,
    "matched_input": True,
}


def _add_test_routes(app: FastAPI) -> None:
    @app.post("/_test/write")
    async def write(caller: WriteCaller) -> dict[str, str]:
        return {"app": caller.app, "actor": caller.actor}

    @app.get("/_test/read")
    async def read(caller: ReadCaller) -> dict[str, str]:
        return {"app": caller.app, "actor": caller.actor}

    @app.get("/_test/boom")
    async def boom(_: Annotated[Caller, Depends(lambda: Caller("x", "y"))]) -> None:
        raise RuntimeError("secret internals SELECT * FROM core.customer")


# ---- health -----------------------------------------------------------------------------------


def test_health_live_needs_no_auth_and_no_db(client: TestClient) -> None:
    r = client.get("/api/v1/health/live")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_health_ready_selects_one(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get("/api/v1/health/ready")
    assert r.status_code == 200
    assert fake_engine.conn.calls[0][0] == "SELECT 1"


def test_health_ready_503_when_db_down(client: TestClient, app: FastAPI) -> None:
    from cem.api.deps import get_engine

    app.dependency_overrides[get_engine] = lambda: FakeEngine(error=OSError("refused"))
    r = client.get("/api/v1/health/ready")
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "not_ready"


# ---- auth -------------------------------------------------------------------------------------


def test_missing_key_is_401_with_error_shape(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get(LOOKUP, params={"key": "x"})
    assert r.status_code == 401
    err = r.json()["error"]
    assert err["code"] == "unauthorized"
    assert err["request_id"]
    assert r.headers["WWW-Authenticate"] == "Bearer"
    assert fake_engine.conn.calls == []  # nothing reached the database


def test_bad_key_is_401(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get(LOOKUP, params={"key": "x"}, headers=auth("not-a-real-key-123456"))
    assert r.status_code == 401
    assert r.json()["error"]["message"] == "Invalid API key"


def test_wrong_scheme_is_401(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get(LOOKUP, params={"key": "x"}, headers={"Authorization": f"Basic {APP_KEY}"})
    assert r.status_code == 401


def test_good_key_reads_and_defaults_actor_to_app_name(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    fake_engine.conn.rows = [ROW]
    r = client.get(LOOKUP, params={"key": "0015000000ABCDEFAA"}, headers=auth())
    assert r.status_code == 200
    assert r.json() == [ROW]
    # first statement of the transaction is the UTC / ISO / actor line, actor = app name
    sql, params = fake_engine.conn.calls[0]
    assert sql == str(SESSION_SETTINGS_TIMEOUT_SQL)  # reads carry the API read timeout
    assert params == {"actor": "dashboards", "timeout_ms": "15000"}  # no header: the app name
    assert "core.lookup_by_any_id" in fake_engine.conn.calls[1][0]
    assert fake_engine.conn.calls[1][1] == {"key": "0015000000ABCDEFAA"}


def test_second_key_resolves_to_its_own_app(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get(LOOKUP, params={"key": "x"}, headers=auth(OTHER_KEY))
    assert r.status_code == 200
    assert fake_engine.conn.calls[0][1] == {"actor": "cost-form", "timeout_ms": "15000"}


def test_read_actor_header_overrides_default(client: TestClient, fake_engine: FakeEngine) -> None:
    client.get(LOOKUP, params={"key": "x"}, headers=auth(actor="jane@msp.example"))
    assert fake_engine.conn.calls[0][1] == {
        "actor": "dashboards/jane@msp.example",
        "timeout_ms": "15000",
    }


def test_lookup_no_match_is_empty_list(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get(LOOKUP, params={"key": "nope"}, headers=auth())
    assert r.status_code == 200
    assert r.json() == []


def test_lookup_requires_key(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get(LOOKUP, headers=auth())
    assert r.status_code == 422
    err = r.json()["error"]
    assert err["code"] == "validation_error"
    assert "key" in err["message"]


# ---- actor rules (write requests) -------------------------------------------------------------


def test_write_requires_actor_header(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    r = client.post("/_test/write", headers=auth())
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "actor_required"


def test_write_with_actor_ok(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    r = client.post("/_test/write", headers=auth(actor="Jane Doe"))
    assert r.status_code == 200
    assert r.json() == {"app": "dashboards", "actor": "dashboards/Jane Doe"}


def test_write_without_key_is_401_before_actor_check(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    r = client.post("/_test/write", headers={"X-CEM-Actor": "Jane"})
    assert r.status_code == 401


def test_actor_with_control_chars_or_blank_is_rejected(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    for bad in ("   ", "a" * 201, "bad\x07actor"):
        r = client.post("/_test/write", headers=auth(actor=bad))
        assert r.status_code == 400, bad
        assert r.json()["error"]["code"] == "invalid_actor"


def test_actor_is_refused_not_clipped_when_app_plus_person_exceed_200(
    app: FastAPI, client: TestClient
) -> None:
    """The audit actor is '<app>/<person>' (200 characters at most, the log table's CHECK): the
    person may use 200 - len(app) - 1. App 'dashboards' is 10 long, so the cap is 189."""
    _add_test_routes(app)
    r = client.post("/_test/write", headers=auth(actor="p" * 189))
    assert r.status_code == 200 and len(r.json()["actor"]) == 200
    r = client.post("/_test/write", headers=auth(actor="p" * 190))
    assert r.status_code == 400 and r.json()["error"]["code"] == "invalid_actor"
    assert "189" in r.json()["error"]["message"]  # says what the limit is
    assert "ppp" not in r.text  # never echoes the value
    r = client.get("/_test/read", headers=auth(actor="p" * 190))  # reads too
    assert r.status_code == 400
    r = client.post("/_test/write", headers=auth(OTHER_KEY, actor="p" * 190))  # read key: 403 first
    assert r.status_code == 403


def test_clean_actor_takes_the_app_into_account() -> None:
    from cem.api.auth import clean_actor
    from cem.api.errors import ApiError

    assert clean_actor("x" * 200) == "x" * 200  # without an app: the plain 200 limit
    assert clean_actor("x" * 196, "cli") == "x" * 196
    with pytest.raises(ApiError):
        clean_actor("x" * 197, "cli")


def test_read_route_actor_optional(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    r = client.get("/_test/read", headers=auth())
    assert r.json() == {"app": "dashboards", "actor": "dashboards"}


def test_empty_api_keys_refuse_everything() -> None:
    from cem.config import Settings
    from cem.main import create_app

    app2 = create_app(Settings(_env_file=None, api_keys=""), configure_logs=False)  # type: ignore[call-arg]
    with TestClient(app2) as c:
        assert c.get(LOOKUP, params={"key": "x"}, headers=auth()).status_code == 401


def test_empty_api_keys_log_a_startup_warning(log_capture: Callable[..., LogCapture]) -> None:
    from cem.config import Settings
    from cem.main import create_app

    api_url = "postgresql+psycopg://api:pw@127.0.0.1:1/db"  # set: no api_db_url_fallback warning
    cap = log_capture("INFO")
    create_app(  # type: ignore[call-arg]
        Settings(_env_file=None, api_keys="", api_database_url=api_url), configure_logs=False
    )
    assert [e["message"] for e in cap.events] == ["no_api_keys_configured"]
    cap = log_capture("INFO")
    create_app(  # a configured key: no warning
        Settings(_env_file=None, api_keys=f"a:read:{'z' * 20}", api_database_url=api_url),
        configure_logs=False,  # type: ignore[call-arg]
    )
    assert cap.events == []


# ---- error shape ------------------------------------------------------------------------------


def test_unknown_route_has_error_shape(client: TestClient) -> None:
    r = client.get("/api/v1/nope")
    assert r.status_code == 404
    err = r.json()["error"]
    assert set(err) == {"code", "message", "request_id"}
    assert err["code"] == "not_found"


def test_request_id_is_echoed_or_generated(client: TestClient) -> None:
    r = client.get("/api/v1/health/live", headers={"X-Request-ID": "abc-123"})
    assert r.headers["X-Request-ID"] == "abc-123"
    r = client.get("/api/v1/health/live", headers={"X-Request-ID": "bad id\twith spaces"})
    assert r.headers["X-Request-ID"] != "bad id\twith spaces"
    assert len(r.headers["X-Request-ID"]) == 32


def test_db_unavailable_maps_to_503_without_leaking_sql(client: TestClient, app: FastAPI) -> None:
    from cem.api.deps import get_engine

    boom = OperationalError(
        "SELECT * FROM core.lookup_by_any_id(%(key)s)", {"key": "SECRET-KEY"}, Exception("refused")
    )
    app.dependency_overrides[get_engine] = lambda: FakeEngine(error=boom)
    r = client.get(LOOKUP, params={"key": "x"}, headers=auth())
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "database_unavailable"
    assert "SELECT" not in r.text and "SECRET-KEY" not in r.text


def test_a_cancelled_read_is_a_query_timeout_not_an_outage(
    client: TestClient, app: FastAPI
) -> None:
    from cem.api.deps import get_engine

    boom = OperationalError(
        "SELECT * FROM core.lookup_by_any_id(%(key)s)",
        {"key": "SECRET-KEY"},
        psycopg.errors.QueryCanceled("canceling statement due to statement timeout"),
    )
    app.dependency_overrides[get_engine] = lambda: FakeEngine(error=boom)
    r = client.get(LOOKUP, params={"key": "x"}, headers=auth())
    assert (
        r.status_code == 503 and "Retry-After" not in r.headers
    )  # the same request would time out again
    assert r.json()["error"]["code"] == "query_timeout"
    assert (
        "SELECT" not in r.text and "SECRET-KEY" not in r.text and "statement timeout" not in r.text
    )


def test_other_db_error_maps_to_500_without_leaking_sql(client: TestClient, app: FastAPI) -> None:
    from cem.api.deps import get_engine

    boom = IntegrityError("INSERT INTO fin.cost_entry ...", {"amount": 1}, Exception("dup"))
    app.dependency_overrides[get_engine] = lambda: FakeEngine(error=boom)
    r = client.get(LOOKUP, params={"key": "x"}, headers=auth())
    assert r.status_code == 500
    assert r.json()["error"]["code"] == "database_error"
    assert "INSERT" not in r.text


def test_unhandled_exception_is_500_error_shape(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    r = client.get("/_test/boom")
    assert r.status_code == 500
    body = r.json()
    assert body["error"]["code"] == "internal_error"
    assert "secret internals" not in r.text


# ---- scopes and the app/person actor ----------------------------------------------------------


def test_read_scope_cannot_write_but_operate_can(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    r = client.post("/_test/write", headers=auth(OTHER_KEY, actor="Jane"))
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "forbidden_scope"
    assert client.post("/_test/write", headers=auth(APP_KEY, actor="Jane")).status_code == 200


def test_actor_is_app_slash_person_in_the_audit_session(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    client.get(LOOKUP, params={"key": "x"}, headers=auth(OTHER_KEY, actor="alice"))
    assert fake_engine.conn.calls[0][1] == {"actor": "cost-form/alice", "timeout_ms": "15000"}


def test_actor_header_is_decoded_as_utf8(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    headers = {"Authorization": f"Bearer {APP_KEY}", "X-CEM-Actor": "José Müller".encode()}
    r = client.post("/_test/write", headers=headers)
    assert r.status_code == 200
    assert r.json()["actor"] == "dashboards/José Müller"


def test_clean_actor_redecodes_latin1_header_bytes_as_utf8() -> None:
    from cem.api.auth import clean_actor

    # Starlette hands over the raw header bytes decoded as latin-1
    assert clean_actor("José".encode().decode("latin-1")) == "José"
    assert clean_actor("  Jane  ") == "Jane"


def test_clean_actor_rejects_bad_bytes_and_control_characters() -> None:
    from cem.api.auth import clean_actor
    from cem.api.errors import ApiError

    bad = [
        b"\xff\xfe",  # not UTF-8
        b"a\x80b",  # lone continuation byte
        "a\u0085b".encode(),  # C1 control (NEL)
        "a\u009fb".encode(),  # C1 control
        b"a\x7fb",  # DEL
        b"a\x00b",  # C0
        b"a\x1fb",  # C0
        "a\u202eb".encode(),  # bidi override
        "a\u2028b".encode(),  # line separator
        b"   ",
        b"x" * 201,
    ]
    for value in bad:
        with pytest.raises(ApiError) as info:
            clean_actor(value.decode("latin-1"))
        assert info.value.status_code == 400 and info.value.code == "invalid_actor", value
    with pytest.raises(ApiError):  # a char above latin-1 cannot have come off the wire
        clean_actor("\u4e2d")


def test_actor_refuses_invisible_private_unassigned_and_non_nfc_names() -> None:
    from cem.api.auth import clean_actor
    from cem.api.errors import ApiError

    bad = [
        "a\ue000b",  # Co: private use
        "a\u0378b",  # Cn: unassigned
        "a\u115fb",  # Hangul choseong filler
        "a\u1160b",  # Hangul jungseong filler
        "a\u3164b",  # Hangul filler
        "a\uffa0b",  # halfwidth Hangul filler
        "a\u2800b",  # Braille blank
        "e\u0301",  # not NFC: refused, never normalised
    ]
    for value in bad:
        with pytest.raises(ApiError) as info:
            clean_actor(value.encode("utf-8").decode("latin-1"))
        assert info.value.status_code == 400 and info.value.code == "invalid_actor", value
    # the NFC spelling of the same name is fine and comes back unchanged
    assert clean_actor("\u00e9lise".encode().decode("latin-1")) == "\u00e9lise"


def test_actor_with_control_characters_is_400_end_to_end(app: FastAPI, client: TestClient) -> None:
    _add_test_routes(app)
    for bad in (b"a\x7fb", "a\u0085b".encode(), "a\u202eb".encode()):
        headers = {"Authorization": f"Bearer {APP_KEY}", "X-CEM-Actor": bad}
        r = client.post("/_test/write", headers=headers)
        assert r.status_code == 400, repr(bad)
        assert r.json()["error"]["code"] == "invalid_actor"


# ---- OpenAPI ----------------------------------------------------------------------------------


def _ops(app: FastAPI) -> dict[tuple[str, str], dict]:
    schema = app.openapi()
    return {
        (path, method): op for path, item in schema["paths"].items() for method, op in item.items()
    }


def test_openapi_declares_the_actor_header_required_on_writes_only(app: FastAPI) -> None:
    for (path, method), op in _ops(app).items():
        actor = [p for p in op.get("parameters", []) if p["name"] == "X-CEM-Actor"]
        if method == "post" and path not in READ_ONLY_POSTS:
            assert actor and actor[0]["required"] is True, path
        elif actor:
            assert actor[0]["required"] is False, path


def test_openapi_declares_bearer_security_except_on_health(app: FastAPI) -> None:
    schema = app.openapi()
    scheme = schema["components"]["securitySchemes"]["BearerAuth"]
    assert scheme["type"] == "http" and scheme["scheme"] == "bearer"
    for (path, _), op in _ops(app).items():
        if "/health/" in path and not path.endswith(("/feeds/health",)) and "feeds" not in path:
            assert op["security"] == [], path  # explicitly public, not merely unannotated
        else:
            assert op["security"] == [{"BearerAuth": []}], path


def test_openapi_start_job_documents_200_201_location_and_conflicts(app: FastAPI) -> None:
    op = _ops(app)[("/api/v1/ingest/jobs", "post")]
    r = op["responses"]
    assert {"200", "201", "400", "401", "403", "404", "409", "422", "500", "503"} <= set(r)
    assert "Location" in r["201"]["headers"]
    assert "conflicting_active_job" in r["409"]["description"]
    for code in ("feed_disabled", "shadow_purged", "shadow_not_ready", "invalid_job_state"):
        assert code in r["409"]["description"]


def test_openapi_errors_only_where_they_can_happen(app: FastAPI) -> None:
    ops = _ops(app)
    live = ops[("/api/v1/health/live", "get")]["responses"]
    assert set(live) == {"200", "500"}
    assert "503" in ops[("/api/v1/health/ready", "get")]["responses"]
    for (path, method), op in ops.items():
        codes = set(op["responses"])
        # 403 (forbidden_scope) where the operate scope is needed: every write, and the controls
        # history, which names the people who acted.
        operate_only = (method == "post" and path not in READ_ONLY_POSTS) or path.endswith(
            "/jobs/{job_id}/controls"
        )
        assert ("403" in codes) == operate_only, path
        if method == "get" and path.endswith(("/status", "/late", "/feeds/health")):
            assert "404" not in codes and "409" not in codes, path
    assert "409" not in ops[("/api/v1/feeds/{source_system}/{entity}/pause", "post")]["responses"]


def test_openapi_operation_ids_are_stable_tag_name(app: FastAPI) -> None:
    ids = {op["operationId"] for op in _ops(app).values()}
    assert {
        "health_live", "health_ready", "customers_lookup", "feeds_feed_health", "feeds_pause_feed",
        "ingest_start_job", "ingest_list_jobs", "ingest_get_job", "ingest_get_job_parity",
        "ingest_pause_job", "ingest_cancel_job", "ingest_status", "ingest_parity_diffs",
    } <= ids  # fmt: skip
    assert len(ids) == len(_ops(app))


def test_openapi_request_models_carry_descriptions_and_examples(app: FastAPI) -> None:
    schemas = app.openapi()["components"]["schemas"]
    job = schemas["JobCreate"]["properties"]
    for name in ("kind", "source_system", "window_from", "start_watermark", "priority", "parity"):
        assert job[name].get("description") or job[name].get("examples"), name
    assert schemas["FeedPause"]["properties"]["until"]["description"]
    assert (
        "stopped" in schemas["FeedHealthRow"]["properties"]["last_run_status"]["anyOf"][0]["enum"]
    )


def test_enums_are_shared_between_filters_and_responses(app: FastAPI) -> None:
    ops = _ops(app)
    params = {p["name"]: p for p in ops[("/api/v1/ingest/jobs", "get")]["parameters"]}
    status_enum = params["status"]["schema"]["anyOf"][0]["enum"]
    job_props = app.openapi()["components"]["schemas"]["JobOut"]["properties"]
    assert job_props["status"]["enum"] == status_enum
    assert "cancelled" in status_enum


def test_docs_are_served_in_dev_only(client: TestClient) -> None:
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 200, path


def test_docs_are_disabled_outside_dev() -> None:
    from cem.config import Settings
    from cem.main import create_app

    s = Settings(  # type: ignore[call-arg]
        _env_file=None,
        environment="prod",
        api_keys=f"a:operate:{'z' * 20}",
        database_url=(
            "postgresql+psycopg://cem:pw@db.example.com/cem?sslmode=verify-full&sslrootcert=system"
        ),
        api_database_url_fallback="allow",  # outside dev the API otherwise needs its own role
    )
    with TestClient(create_app(s, configure_logs=False)) as c:
        for path in ("/docs", "/redoc", "/openapi.json"):
            assert c.get(path).status_code == 404, path
        assert c.get("/api/v1/health/live").status_code == 200


# ---- customers lookup -------------------------------------------------------------------------


def test_lookup_rejects_whitespace_only_and_overlong_keys(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    for bad in ("   ", "\t\n", "k" * 201):
        r = client.get(LOOKUP, params={"key": bad}, headers=auth())
        assert r.status_code == 422, repr(bad)
        assert r.json()["error"]["fields"] == ["query.key"]
    assert not any("lookup_by_any_id" in sql for sql, _ in fake_engine.conn.calls)


# ---- logging safety ---------------------------------------------------------------------------


def test_unhandled_exception_is_logged_once_with_type_and_frames_but_no_message(
    app: FastAPI, client: TestClient, log_capture: Callable[..., LogCapture]
) -> None:
    cap = log_capture("INFO")
    _add_test_routes(app)
    r = client.get("/_test/boom")
    assert r.status_code == 500
    errors = [e for e in cap.events if e["level"] == "error"]
    assert len(errors) == 1
    entry = errors[0]
    assert entry["message"] == "request_completed"
    assert entry["request_id"] == r.headers["X-Request-ID"]
    assert entry["error_type"] == "RuntimeError"
    assert entry["outcome"] == "failure" and entry["status_code"] == 500
    assert any(f.endswith(":boom") for f in entry["frames"])
    assert "secret internals" not in cap.text
    assert "Exception in ASGI application" not in cap.text
    assert "exc_info" not in entry and "exception" not in entry


def test_safe_exception_processor_strips_messages_from_any_log(
    log_capture: Callable[..., LogCapture],
) -> None:
    import logging

    cap = log_capture("INFO")
    try:
        raise ValueError("password=hunter2")
    except ValueError:
        structlog.get_logger("cem.t").exception("it_failed")
        logging.getLogger("stdlib").exception("stdlib_failed")
    assert "hunter2" not in cap.text
    for event in cap.events:
        assert event["error_type"] == "ValueError"
        assert event["service"] == "cem-test"


def test_legacy_key_entries_are_logged_as_a_deprecation(
    log_capture: Callable[..., LogCapture],
) -> None:
    from cem.config import Settings
    from cem.main import create_app

    cap = log_capture("INFO")
    s = Settings(  # type: ignore[call-arg]
        _env_file=None,
        api_keys=f"old:{'q' * 20}",
        api_database_url="postgresql+psycopg://api:pw@127.0.0.1:1/db",
    )
    create_app(s, configure_logs=False)
    events = cap.events
    assert events[0]["message"] == "api_key_without_scope_is_read_only"
    assert events[0]["app"] == "old"
    assert "q" * 20 not in cap.text


def test_openapi_declares_retry_after_on_the_control_routes_409(app: FastAPI) -> None:
    paths = app.openapi()["paths"]
    for action in ("pause", "resume", "cancel"):
        response = paths[f"/api/v1/ingest/jobs/{{job_id}}/{action}"]["post"]["responses"]["409"]
        header = response["headers"]["Retry-After"]
        assert header["schema"]["type"] == "integer", action
        assert "content" in response  # still the shared error shape


# ---- the read transaction closes before the response is sent (G2) ------------------------------


async def test_read_transaction_closes_before_response_start(
    app: FastAPI, fake_engine: FakeEngine
) -> None:
    """A slow client must not pin a pooled connection: the transaction ends before the headers."""
    fake_engine.conn.rows = [ROW]
    events: list[str] = []
    real_aexit = type(fake_engine.begin()).__aexit__

    async def aexit(self: object, *exc: object) -> None:
        events.append("txn_closed")
        return await real_aexit(self, *exc)  # type: ignore[arg-type]

    async def receive() -> dict[str, object]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, object]) -> None:
        events.append(str(message["type"]))

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "path": LOOKUP,
        "raw_path": LOOKUP.encode(),
        "query_string": b"key=x",
        "headers": [(b"authorization", f"Bearer {APP_KEY}".encode())],
        "client": ("127.0.0.1", 1),
        "server": ("test", 80),
        "scheme": "http",
        "root_path": "",
        "app": app,
    }
    from unittest import mock

    with mock.patch.object(type(fake_engine.begin()), "__aexit__", aexit):
        await app(scope, receive, send)  # type: ignore[arg-type]
    assert "txn_closed" in events and "http.response.start" in events, events
    assert events.index("txn_closed") < events.index("http.response.start")


# ---- startup failures never quote the database URL (G5) ----------------------------------------


def test_a_startup_failure_is_logged_without_the_exception_message(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    canary = "CANARYpw9Zq"

    def boom(_settings: object) -> None:
        raise ValueError(f"invalid literal for int() with base 10: '{canary}@host:5432'")

    monkeypatch.setattr("cem.main.create_api_engine", boom)
    client = TestClient(app)
    with structlog.testing.capture_logs() as events, pytest.raises(RuntimeError) as info:
        client.__enter__()
    assert canary not in str(info.value)
    assert info.value.__suppress_context__
    (failed,) = [e for e in events if e["event"] == "startup_failed"]
    assert failed["log_level"] == "critical" and failed["error_type"] == "ValueError"
    assert failed["setting"] == "CEM_DATABASE_URL"
    assert canary not in str(failed)
