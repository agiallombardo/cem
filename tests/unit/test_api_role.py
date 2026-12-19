"""The API's own database role: the setting and its fallback, engine selection, the grant command."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Iterator
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from fastapi import FastAPI
from pydantic import ValidationError
from sqlalchemy.exc import InterfaceError, OperationalError, ProgrammingError
from typer.testing import CliRunner

from cem import cli
from cem.config import Settings, api_fallback_reason, describe_config_error, get_settings
from cem.db import engine as engines
from cem.db import roles
from cem.db.errors import is_db_unavailable
from cem.main import _run_role_check as _REAL_RUN_ROLE_CHECK  # the autouse fixture patches the name
from cem.main import create_app
from tests.conftest import LogCapture

runner = CliRunner()
OWNER_URL = "postgresql+psycopg://owner:owner-pw@db.internal:5432/cem"
API_URL = "postgresql+psycopg://cem_api:api-pw@db.internal:5432/cem"
TLS = "?sslmode=verify-full&sslrootcert=/etc/ssl/ca.pem"


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("CEM_ENVIRONMENT", "dev")
    monkeypatch.setenv("CEM_LOG_LEVEL", "CRITICAL")
    monkeypatch.delenv("CEM_API_DATABASE_URL", raising=False)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _settings(**kw: Any) -> Settings:
    return Settings(_env_file=None, environment="dev", **kw)  # type: ignore[call-arg]


# ---- setting and fallback ----------------------------------------------------------------------


def test_the_api_url_is_unset_by_default_and_blank_means_unset() -> None:
    assert _settings().api_database_url is None
    assert _settings(api_database_url="").api_database_url is None
    assert _settings(api_database_url="  ").api_database_url is None


def test_the_api_url_is_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CEM_API_DATABASE_URL", API_URL)
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert s.api_database_url is not None and s.api_database_url.get_secret_value() == API_URL
    assert "api-pw" not in repr(s)


def test_a_bad_api_url_is_refused_naming_its_setting_without_the_value() -> None:
    with pytest.raises(ValidationError) as caught:
        _settings(api_database_url="postgresql+psycopg://u:p@w@host/db")
    (line,) = describe_config_error(caught.value)
    assert line.startswith("CEM_API_DATABASE_URL: must be a URL like")
    assert "p@w" not in line
    with pytest.raises(ValidationError) as caught:
        _settings(api_database_url="mysql://u:p@host/db")
    assert describe_config_error(caught.value) == [
        "CEM_API_DATABASE_URL: must use the postgresql+psycopg driver (postgresql+psycopg://...)"
    ]


def test_outside_dev_the_api_url_needs_certificate_verification_too() -> None:
    ok = {"environment": "prod", "database_url": OWNER_URL + TLS}
    assert Settings(_env_file=None, api_database_url=API_URL + TLS, **ok)  # type: ignore[call-arg]
    with pytest.raises(ValidationError) as caught:
        Settings(_env_file=None, api_database_url=API_URL, **ok)  # type: ignore[call-arg]
    (line,) = describe_config_error(caught.value)
    assert line.startswith("settings: CEM_API_DATABASE_URL must set sslmode=verify-full")
    with pytest.raises(ValidationError) as caught:
        Settings(  # type: ignore[call-arg]
            _env_file=None, api_database_url=API_URL + "?sslmode=verify-full", **ok
        )
    assert "CEM_API_DATABASE_URL must set sslrootcert" in describe_config_error(caught.value)[0]
    # unset stays valid (the fallback): production is told by a startup warning, not refused
    assert Settings(_env_file=None, **ok).api_database_url is None  # type: ignore[call-arg]


def test_startup_warns_once_without_a_value_when_the_api_url_is_unset(
    log_capture: Callable[..., LogCapture],
) -> None:
    key = f"a:read:{'z' * 20}"
    cap = log_capture("INFO")
    create_app(_settings(api_keys=key, database_url=OWNER_URL), configure_logs=False)
    (event,) = cap.named("api_db_url_fallback")
    assert event["level"] == "warning" and event["reason"] == "unset"
    assert "owner-pw" not in cap.text and "CEM_API_DATABASE_URL" in event["hint"]
    cap = log_capture("INFO")
    create_app(_settings(api_keys=key, api_database_url=API_URL), configure_logs=False)
    assert cap.named("api_db_url_fallback") == []


# ---- startup check of the role the API really connected as -------------------------------------


def test_the_host_is_compared_case_insensitively() -> None:
    a = _settings(
        database_url=OWNER_URL, api_database_url=OWNER_URL.replace("db.internal", "DB.Internal")
    )
    assert api_fallback_reason(a) == "same_role"
    b = _settings(
        database_url=OWNER_URL,
        api_database_url=OWNER_URL.replace("@db.internal:5432/cem", "@/cem?host=DB.INTERNAL"),
    )
    assert api_fallback_reason(b) == "same_role"


def _startup(
    monkeypatch: pytest.MonkeyPatch, outcome: roles.RoleCheck, **kw: Any
) -> tuple[FastAPI, Settings]:
    monkeypatch.setattr("cem.main._run_role_check", lambda _settings: outcome)
    tls = "" if kw.get("environment", "dev") == "dev" else TLS
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        **{"environment": "dev", **kw},
        database_url=OWNER_URL + tls,
        api_database_url=API_URL + tls,
    )
    return create_app(settings, configure_logs=False), settings


REASONS = [
    "owner",
    "member of the owner role",
    "superuser",
    "BYPASSRLS",
    "member of pg_write_all_data",
    "member of pg_read_all_data",
    "member of pg_maintain",
    "superuser (login role)",
]


@pytest.mark.parametrize("why", REASONS)
def test_outside_dev_an_api_role_with_owner_rights_refuses_to_start(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    log_capture: Callable[..., LogCapture],
    why: str,
) -> None:
    cap = log_capture("INFO")
    with pytest.raises(SystemExit) as stop:  # raised by create_app itself, not by the lifespan
        _startup(monkeypatch, roles.RoleCheck(reason=why), environment="prod")
    assert stop.value.code == 2
    err = capsys.readouterr().err
    assert err.startswith("error: invalid configuration\n") and f"({why})" in err
    assert "api-pw" not in err + cap.text and "cem_api" not in err + cap.text
    (event,) = cap.named("startup_failed")
    assert event["level"] == "critical" and event["reason"] == "owner_rights"


def test_in_dev_or_with_fallback_allow_owner_rights_only_warn(
    monkeypatch: pytest.MonkeyPatch, log_capture: Callable[..., LogCapture]
) -> None:
    cap = log_capture("INFO")
    _startup(monkeypatch, roles.RoleCheck(reason="superuser"))
    (event,) = cap.named("api_db_url_fallback")
    assert event["level"] == "warning" and event["reason"] == "owner_rights"
    cap = log_capture("INFO")
    _startup(
        monkeypatch,
        roles.RoleCheck(reason="owner"),
        environment="staging",
        api_database_url_fallback="allow",
    )
    assert len(cap.named("api_db_url_fallback")) == 1


def test_a_plain_api_role_starts_quietly(
    monkeypatch: pytest.MonkeyPatch, log_capture: Callable[..., LogCapture]
) -> None:
    cap = log_capture("INFO")
    _startup(monkeypatch, roles.RoleCheck(), environment="prod")
    assert cap.named("api_db_url_fallback") == [] and cap.named("api_role_check_skipped") == []


def test_an_unreachable_database_skips_the_check_with_a_value_free_warning(
    monkeypatch: pytest.MonkeyPatch, log_capture: Callable[..., LogCapture]
) -> None:
    cap = log_capture("INFO")
    _startup(
        monkeypatch,
        roles.RoleCheck(skipped=True, error=ConnectionError("password=api-pw refused")),
        environment="prod",
    )
    (event,) = cap.named("api_role_check_skipped")
    assert event["level"] == "warning" and "api-pw" not in cap.text


def test_outside_dev_a_check_that_fails_for_another_reason_refuses_to_start(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    log_capture: Callable[..., LogCapture],
) -> None:
    boom = roles.RoleCheck(
        reason=roles.ROLE_CHECK_FAILED, error=ProgrammingError("SELECT 1", {}, Exception("api-pw"))
    )
    cap = log_capture("INFO")
    with pytest.raises(SystemExit) as stop:
        _startup(monkeypatch, boom, environment="prod")
    assert stop.value.code == 2
    err = capsys.readouterr().err
    assert "the check of the role the API connects as failed" in err
    assert "api-pw" not in err + cap.text
    (event,) = cap.named("startup_failed")
    assert event["reason"] == "role_check_failed"
    cap = log_capture("INFO")  # dev: a warning, the API starts
    _startup(monkeypatch, boom)
    (warned,) = cap.named("api_role_check_skipped")
    assert warned["level"] == "warning" and "api-pw" not in cap.text


def _psycopg_error(cls: type[psycopg.Error], sqlstate: str | None) -> psycopg.Error:
    err = cls("x")
    if sqlstate is not None:
        err.sqlstate = sqlstate  # type: ignore[misc,assignment]
    return err


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (ConnectionRefusedError(), True),
        (TimeoutError(), True),
        (OperationalError("s", {}, _psycopg_error(psycopg.OperationalError, None)), True),
        (OperationalError("s", {}, _psycopg_error(psycopg.OperationalError, "08006")), True),
        (OperationalError("s", {}, psycopg.errors.QueryCanceled("x")), True),  # statement timeout
        (InterfaceError("s", {}, _psycopg_error(psycopg.InterfaceError, None)), True),
        # after connect: shutdown, recovery and connection-limit errors are transient
        (OperationalError("s", {}, _psycopg_error(psycopg.OperationalError, "57P01")), True),
        (OperationalError("s", {}, _psycopg_error(psycopg.OperationalError, "57P03")), True),
        (OperationalError("s", {}, _psycopg_error(psycopg.OperationalError, "53300")), True),
        (OperationalError("s", {}, _psycopg_error(psycopg.OperationalError, "53200")), True),
        (ProgrammingError("s", {}, _psycopg_error(psycopg.errors.UndefinedTable, "42P01")), False),
        (
            ProgrammingError(
                "s", {}, _psycopg_error(psycopg.errors.InsufficientPrivilege, "42501")
            ),
            False,
        ),
        (ProgrammingError("s", {}, psycopg.errors.UndefinedTable("x")), False),
        (ProgrammingError("s", {}, psycopg.errors.InsufficientPrivilege("x")), False),
        (ValueError("x"), False),
    ],
)
def test_only_connection_failures_count_as_connectivity(exc: BaseException, expected: bool) -> None:
    assert roles.is_connectivity_error(exc) is expected


def test_the_startup_check_reports_a_database_error_as_a_failure_not_a_skip() -> None:
    class _Conn:
        def __enter__(self) -> Any:
            raise ProgrammingError("s", {}, psycopg.errors.InsufficientPrivilege("x"))

        def __exit__(self, *a: object) -> None:
            return None

    class _Engine:
        def connect(self) -> _Conn:
            return _Conn()

    check = roles.startup_role_check(_Engine())  # type: ignore[arg-type]
    assert check.reason == roles.ROLE_CHECK_FAILED and not check.skipped

    class _Down(_Conn):
        def __enter__(self) -> Any:
            raise OperationalError("s", {}, _psycopg_error(psycopg.OperationalError, None))

    _Engine.connect = lambda self: _Down()  # type: ignore[method-assign]
    assert roles.startup_role_check(_Engine()).skipped  # type: ignore[arg-type]


def test_the_check_engine_is_sync_and_adds_no_options(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlalchemy.pool import NullPool

    eng = engines.create_api_check_engine(
        _settings(database_url=OWNER_URL, api_database_url=API_URL)
    )
    try:
        assert not eng.dialect.is_async and isinstance(eng.pool, NullPool)
        assert eng.url.render_as_string(hide_password=False) == API_URL
    finally:
        eng.dispose()
    seen: dict[str, Any] = {}

    def fake(url: str, **kw: Any) -> object:
        seen.update(kw, url=url)
        return object()

    monkeypatch.setattr(engines, "create_sync_engine", fake)
    opts = "?options=-c%20role%3Dx"
    engines.create_api_check_engine(
        _settings(database_url=OWNER_URL, api_database_url=API_URL + opts)
    )
    assert seen["url"].endswith(opts)  # the URL query is passed through untouched
    assert "options" not in seen["connect_args"]  # nothing of ours replaces it
    assert seen["connect_args"]["connect_timeout"] == engines.ROLE_CHECK_TIMEOUT_S
    engines.create_api_check_engine(
        _settings(database_url=OWNER_URL, api_database_url=API_URL + "?connect_timeout=2")
    )
    assert "connect_timeout" not in seen["connect_args"]  # the URL's own value wins


def test_the_whole_startup_check_has_one_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading
    import time

    import cem.main as main

    release, disposed = threading.Event(), threading.Event()

    class _Eng:
        def dispose(self) -> None:
            disposed.set()

    monkeypatch.setattr(main, "create_api_check_engine", lambda _s: _Eng())
    monkeypatch.setattr(
        main, "startup_role_check", lambda _e: release.wait(10) and roles.RoleCheck()
    )
    monkeypatch.setattr(main, "ROLE_CHECK_DEADLINE_S", 0.2)
    started = time.monotonic()
    check = _REAL_RUN_ROLE_CHECK(_settings(database_url=OWNER_URL, api_database_url=API_URL))
    assert time.monotonic() - started < 3
    assert check.skipped and isinstance(check.error, TimeoutError) and check.reason is None
    release.set()  # the worker finishes later and still disposes its own engine
    assert disposed.wait(5)


def test_a_timed_out_check_does_not_delay_process_exit() -> None:
    import subprocess
    import sys
    import time

    script = (
        "import time\n"
        "import cem.main as main\n"
        "from cem.config import Settings\n"
        "main.ROLE_CHECK_DEADLINE_S = 0.3\n"
        "main._role_check_work = lambda _s: time.sleep(30)\n"
        "s = Settings(_env_file=None, environment='dev',\n"
        f"    database_url={OWNER_URL!r}, api_database_url={API_URL!r})\n"
        "c = main._run_role_check(s)\n"
        "assert c.skipped and isinstance(c.error, TimeoutError)\n"
    )
    started = time.monotonic()
    done = subprocess.run([sys.executable, "-c", script], timeout=20, capture_output=True)  # noqa: S603
    assert done.returncode == 0, done.stderr.decode()
    assert time.monotonic() - started < 5


# ---- the first connection after a skipped check ------------------------------------------------


class _Cur:
    def __init__(self, db: _DbApi) -> None:
        self.db = db
        self.description: list[tuple[str]] = []
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str) -> None:
        self.db.statements.append(sql)
        if self.db.fail:
            raise self.db.fail
        if sql.startswith("SET LOCAL"):
            return
        rows = self.db.rows.pop(0)
        self.description = [(k,) for k in rows[0]]
        self._rows = [tuple(r.values()) for r in rows]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows

    def close(self) -> None:
        return None


_FLAGS = [
    "owns_object",
    "owns_db",
    "rolsuper",
    "rolbypassrls",
    "rolreplication",
    "owner_member",
    "member_super",
    "member_bypassrls",
    "member_replication",
    "exec_program",
    "read_files",
    "write_files",
    "write_all",
    "read_all",
    "maintain",
]


def _row(*held: str, current: bool = True, session: bool = True) -> dict[str, Any]:
    return {
        "is_current": current,
        "is_session": session,
        **dict.fromkeys(_FLAGS, False),
        **dict.fromkeys(held, True),
    }


class _DbApi:
    """A DBAPI connection answering the check's ONE query (both identities in one result)."""

    def __init__(self, held: str | None = None, fail: Exception | None = None) -> None:
        self.rows = [[_row(held) if held else _row()]]
        self.fail, self.rollbacks = fail, 0
        self.statements: list[str] = []

    def cursor(self) -> _Cur:
        return _Cur(self)

    def rollback(self) -> None:
        self.rollbacks += 1


def test_the_first_connection_of_a_plain_role_ends_the_checking() -> None:
    guard = roles.RoleGuard(enforce=True)
    first = _DbApi()
    guard(first)
    assert first.rollbacks == 1 and not first.rows  # one query, both identities
    assert first.statements[0] == "SET LOCAL statement_timeout = '5s'"
    assert sum(q.startswith("WITH owners") for q in first.statements) == 1
    guard(_DbApi(held="rolsuper"))  # never looked at again: the role was shown to be plain


def test_an_owner_like_first_connection_refuses_it_and_every_later_one_outside_dev(
    log_capture: Callable[..., LogCapture],
) -> None:
    cap = log_capture("INFO")
    guard = roles.RoleGuard(enforce=True)
    with pytest.raises(psycopg.OperationalError) as caught:
        guard(_DbApi(held="rolsuper"))
    assert is_db_unavailable(caught.value)  # the API answers 503 database_unavailable
    with pytest.raises(psycopg.OperationalError):
        guard(_DbApi())  # a later connection fails without being looked at again
    (event,) = cap.named("startup_failed")  # logged once
    assert event["level"] == "critical" and event["reason"] == "owner_rights"


def test_an_owner_like_first_connection_only_warns_in_dev_or_with_allow(
    log_capture: Callable[..., LogCapture],
) -> None:
    cap = log_capture("INFO")
    guard = roles.RoleGuard(enforce=False)
    guard(_DbApi(held="maintain"))
    guard(_DbApi(held="rolsuper"))  # allowed and not checked again
    (event,) = cap.named("api_db_url_fallback")
    assert event["level"] == "warning" and event["reason"] == "owner_rights"


def test_the_guard_keeps_checking_while_the_database_is_unreachable() -> None:
    guard = roles.RoleGuard(enforce=True)
    with pytest.raises(OSError):
        guard(_DbApi(fail=ConnectionResetError()))
    with pytest.raises(psycopg.OperationalError):  # the next connection is checked
        guard(_DbApi(held="owns_object"))


def test_a_guard_check_that_fails_for_another_reason_refuses_that_connection_only(
    log_capture: Callable[..., LogCapture],
) -> None:
    cap = log_capture("INFO")
    guard = roles.RoleGuard(enforce=True)
    with pytest.raises(psycopg.OperationalError):
        guard(_DbApi(fail=psycopg.errors.InsufficientPrivilege("x")))
    (event,) = cap.named("startup_failed")
    assert event["reason"] == "role_check_failed"
    guard(_DbApi())  # the next connection is checked afresh: clean, so allowed, and checking ends
    assert guard._done
    # and a transient post-connect error (recovery, connection limit) is not latched either
    guard = roles.RoleGuard(enforce=True)
    err = psycopg.errors.CannotConnectNow("x")
    with pytest.raises(psycopg.errors.CannotConnectNow):
        guard(_DbApi(fail=err))
    guard(_DbApi())
    assert guard._done


def test_the_guard_latches_a_refusal_only_for_a_positive_owner_like_result() -> None:
    guard = roles.RoleGuard(enforce=True)
    with pytest.raises(psycopg.OperationalError):
        guard(_DbApi(held="owns_db"))
    with pytest.raises(psycopg.OperationalError, match="owner-rights check") as caught:
        guard(_DbApi())  # latched: the next connection fails unexamined
    assert "has owner rights" not in str(caught.value)


@pytest.mark.parametrize(
    ("held", "expected"),
    [
        (("owns_object",), "owner"),
        (("owns_db",), "owner of the database"),
        # a superuser is a member of everything: the superuser reason comes first
        (("rolsuper", "owner_member", "member_super", "read_all"), "superuser"),
        (("member_super",), "member of a superuser role"),
        (("member_bypassrls",), "member of a BYPASSRLS role"),
        (("member_replication",), "member of a REPLICATION role"),
        (("rolreplication",), "REPLICATION"),
        (("exec_program",), "member of pg_execute_server_program"),
        (("read_files",), "member of pg_read_server_files"),
        (("write_files",), "member of pg_write_server_files"),
        ((), None),
    ],
)
def test_the_reason_phrase_for_each_right(held: tuple[str, ...], expected: str | None) -> None:
    assert roles.reason_from_row(SimpleNamespace(**_row(*held))) == expected


def test_the_login_role_is_reported_when_only_the_session_user_holds_the_right() -> None:
    db = _DbApi()
    db.rows = [[_row(current=True, session=False), _row("rolsuper", current=False, session=True)]]
    assert roles.owner_like_reason_dbapi(db) == "superuser (login role)"


def test_the_check_query_is_schema_qualified() -> None:
    import re

    sql = roles._rights_sql(roles._CHECK_WHERE)
    assert not re.search(r"(?<![.\w])pg_(roles|class|namespace|database|has_role)\b", sql)
    assert "pg_catalog.current_database()" in sql


def test_the_guard_is_installed_on_the_api_engine_only_after_a_skipped_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi.testclient import TestClient

    installed: list[bool] = []
    monkeypatch.setattr(roles.RoleGuard, "install", lambda self, engine: installed.append(True))
    for outcome, expect in ((roles.RoleCheck(), []), (roles.RoleCheck(skipped=True), [True])):
        installed.clear()
        app, _ = _startup(monkeypatch, outcome)
        with TestClient(app):
            pass
        assert installed == expect


# ---- engine selection --------------------------------------------------------------------------


def _urls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    seen: list[str] = []

    class _Engine:
        async def dispose(self) -> None:
            return None

    def fake(url: str, **_kw: object) -> object:
        seen.append(url)
        return _Engine()

    monkeypatch.setattr(engines, "create_async_engine", fake)
    return seen


def test_the_api_engine_uses_the_api_url_and_everything_else_the_owner_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _urls(monkeypatch)
    both = _settings(database_url=OWNER_URL, api_database_url=API_URL)
    engines.create_api_engine(both)
    engines.create_engine(both)  # worker, scheduler, CLI
    assert seen == [API_URL, OWNER_URL]


def test_the_api_engine_falls_back_to_the_owner_url(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _urls(monkeypatch)
    only_owner = _settings(database_url=OWNER_URL)
    assert not engines.api_url_is_set(only_owner)
    engines.create_api_engine(only_owner)
    assert seen == [OWNER_URL]


def test_the_app_builds_the_api_engine_not_the_owner_one(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi.testclient import TestClient

    seen = _urls(monkeypatch)
    app = create_app(
        _settings(database_url=OWNER_URL, api_database_url=API_URL), configure_logs=False
    )
    with TestClient(app):
        pass
    assert seen == [API_URL]


# ---- the grants --------------------------------------------------------------------------------


def test_no_grant_is_broader_than_the_api_needs() -> None:
    sql = "\n".join(s for _, s in roles.GRANT_TEMPLATES)
    for word in (
        "ALL",
        "CREATE",
        "TRUNCATE",
        "TRIGGER",
        "REFERENCES",
        "DELETE",
        "OPTION",
        "DEFAULT",
        "EXECUTE",
        "fin.",
        "summary.",
        "source_record",
        "shadow_record",
    ):
        assert not re.search(rf"\b{re.escape(word)}", sql), word
    for _, statement in roles.GRANT_TEMPLATES:
        assert statement.startswith("GRANT ") and statement.endswith(" TO {role}")
    # writes are column-level except the audit log insert (README group audit_core)
    for _, statement in roles.GRANT_TEMPLATES:
        if re.match(r"GRANT (INSERT|UPDATE)", statement):
            assert "(" in statement or "core.audit_log" in statement, statement
    assert roles.GRANT_TEMPLATES[-1][1] == "GRANT INSERT ON core.audit_log TO {role}"


@pytest.mark.parametrize(
    "bad",
    ["", "a b", 'a"b', "a;b", "1abc", "public", "PUBLIC", "pg_write_all_data", "x" * 64, "a'b"],
)
def test_a_bad_role_name_is_refused(bad: str) -> None:
    with pytest.raises(roles.InvalidRoleError):
        roles.validate_role(bad)


def test_the_role_is_quoted_in_every_statement() -> None:
    p = roles.plan("cem-api")
    assert len(p.statements) == len(roles.GRANT_TEMPLATES)
    assert all(s.endswith(' TO "cem-api"') for s in p.statements)


def test_print_emits_the_sql_without_a_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_db(*a: object, **k: object) -> None:
        raise AssertionError("--print must not connect")

    monkeypatch.setattr(cli, "_setup", no_db)
    monkeypatch.setattr(cli, "_with_engine", no_db)
    r = runner.invoke(cli.app, ["db", "api-role", "grant", "cem_api", "--print"])
    assert r.exit_code == 0, r.output
    lines = r.output.splitlines()
    assert lines[0] == "BEGIN;" and lines[-1] == "COMMIT;"
    grants = [ln for ln in lines if ln.startswith("GRANT ")]
    assert len(grants) == len(roles.GRANT_TEMPLATES)
    assert all(ln.endswith(";") and ' TO "cem_api";' in ln for ln in grants)
    assert sum(ln.startswith("-- ") for ln in lines) == len(grants) + 1  # + the revokes' heading
    revokes = [ln for ln in lines if ln.startswith("REVOKE ")]
    assert len(revokes) == len(roles.REVOKE_TEMPLATES)
    assert lines.index(revokes[-1]) < lines.index(grants[0])  # converge: revoke first
    for schema in ("core", "landing", "fin", "summary"):
        assert f'REVOKE ALL ON ALL TABLES IN SCHEMA {schema} FROM "cem_api";' in revokes


def test_a_bad_role_name_exits_2_with_the_value_not_echoed() -> None:
    r = runner.invoke(cli.app, ["db", "api-role", "grant", "x;DROP"])
    assert r.exit_code == 2
    assert "error: invalid_input:" in r.output and "DROP" not in r.output


def _run(fn: Any) -> Any:
    return asyncio.run(fn(object()))


def test_the_command_reports_the_count(monkeypatch: pytest.MonkeyPatch) -> None:
    async def granted(engine: Any, role: str) -> tuple[int, int]:
        assert role == "cem_api"
        return 24, 16

    monkeypatch.setattr(roles, "grant", granted)
    monkeypatch.setattr(cli, "_setup", lambda *a, **k: object())
    monkeypatch.setattr(cli, "_with_engine", lambda settings, fn: _run(fn))
    r = runner.invoke(cli.app, ["db", "api-role", "grant", "cem_api"])
    assert r.exit_code == 0, r.output
    assert r.output.splitlines() == ["api role cem_api: 24 revoke and 16 grant statements applied"]


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (
            roles.RoleNotFoundError("no such role; create it (and its password) first"),
            "role_not_found",
        ),
        (
            roles.InvalidRoleError("the role is the one this command connects as (the owner)"),
            "invalid_input",
        ),
    ],
)
def test_a_refused_role_exits_2_and_names_the_reason(
    monkeypatch: pytest.MonkeyPatch, error: Exception, code: str
) -> None:
    async def refuse(engine: Any, role: str) -> int:
        raise error

    monkeypatch.setattr(roles, "grant", refuse)
    monkeypatch.setattr(cli, "_setup", lambda *a, **k: object())
    monkeypatch.setattr(cli, "_with_engine", lambda settings, fn: _run(fn))
    r = runner.invoke(cli.app, ["db", "api-role", "grant", "cem_api"])
    assert r.exit_code == 2
    assert f"error: {code}: {error}" in r.output


def test_grant_runs_every_statement_in_one_transaction() -> None:
    from tests.conftest import FakeConn, FakeEngine

    conn = FakeConn([[], []])
    seen: list[str] = []
    real = conn.execute

    async def spy(statement: Any, params: Any = None) -> Any:
        seen.append(str(statement))
        if "pg_roles" in str(statement):

            class _Res:
                def first(self) -> Any:
                    return SimpleNamespace(**{**_row(), "is_current": False})

            return _Res()
        return await real(statement, params)

    conn.execute = spy  # type: ignore[method-assign]
    engine = FakeEngine(conn)
    revoked, count = asyncio.run(roles.grant(engine, "cem_api"))  # type: ignore[arg-type]
    assert count == len(roles.GRANT_TEMPLATES)
    assert revoked == len(roles.REVOKE_TEMPLATES)
    assert sum(s.startswith("GRANT ") for s in seen) == count
    firsts = [s for s in seen if s.startswith(("REVOKE ", "GRANT "))]
    assert all(s.startswith("REVOKE ") for s in firsts[: len(roles.REVOKE_TEMPLATES)])
    assert all(s.startswith("GRANT ") for s in firsts[len(roles.REVOKE_TEMPLATES) :])


@pytest.mark.parametrize(
    ("flag", "message"),
    [
        ("rolsuper", "superuser"),
        ("rolbypassrls", "BYPASSRLS"),
        ("owner_member", "member of the role that owns the schema"),
        ("is_current", "the owner"),
        ("owns_object", "owner-like rights .owner."),
        ("owns_db", "owner-like rights .owner of the database."),
        ("member_super", "owner-like rights .member of a superuser role."),
        ("exec_program", "owner-like rights .member of pg_execute_server_program."),
        ("write_all", "owner-like rights .member of pg_write_all_data."),
        ("read_all", "owner-like rights .member of pg_read_all_data."),
        ("maintain", "owner-like rights .member of pg_maintain."),
    ],
)
def test_grant_refuses_an_owner_like_role(flag: str, message: str) -> None:
    from tests.conftest import FakeConn, FakeEngine

    conn = FakeConn([])
    seen: list[str] = []

    async def spy(statement: Any, params: Any = None) -> Any:
        seen.append(str(statement))
        row = SimpleNamespace(**{**_row(), "is_current": False})
        setattr(row, flag, True)
        return type("Res", (), {"first": lambda self: row})()

    conn.execute = spy  # type: ignore[method-assign]
    with pytest.raises(roles.InvalidRoleError, match=message) as caught:
        asyncio.run(roles.grant(FakeEngine(conn), "cem_api"))  # type: ignore[arg-type]
    assert "cem_api" not in str(caught.value)
    assert len(seen) == 1  # nothing was revoked or granted


# ---- the API must have its own role outside dev ------------------------------------------------

PROD = {"environment": "prod", "database_url": OWNER_URL + TLS}


def test_the_fallback_reason_compares_parsed_identities() -> None:
    assert api_fallback_reason(_settings(database_url=OWNER_URL)) == "unset"
    assert api_fallback_reason(_settings(database_url=OWNER_URL, api_database_url=API_URL)) is None
    same = "postgresql+psycopg://owner:other-pw@DB.internal:5432/cem?application_name=x"
    # the host is compared case-insensitively (DNS names are)
    assert (
        api_fallback_reason(_settings(database_url=OWNER_URL, api_database_url=same)) == "same_role"
    )
    same = "postgresql+psycopg://owner:other-pw@db.internal/cem?application_name=x"  # default port
    assert (
        api_fallback_reason(_settings(database_url=OWNER_URL, api_database_url=same)) == "same_role"
    )
    other_db = "postgresql+psycopg://owner:p@db.internal:5432/cem2"
    assert api_fallback_reason(_settings(database_url=OWNER_URL, api_database_url=other_db)) is None


@pytest.mark.parametrize("api_url", [None, OWNER_URL.replace("owner-pw", "x") + ""])
def test_outside_dev_startup_refuses_an_api_without_its_own_role(
    api_url: str | None, capsys: pytest.CaptureFixture[str]
) -> None:
    kw: dict[str, Any] = {} if api_url is None else {"api_database_url": api_url + TLS}
    s = Settings(_env_file=None, api_keys=f"a:read:{'z' * 20}", **PROD, **kw)  # type: ignore[call-arg]
    with pytest.raises(SystemExit) as caught:
        create_app(s, configure_logs=False)
    assert caught.value.code == 2
    err = capsys.readouterr().err
    assert "CEM_API_DATABASE_URL" in err and "CEM_API_DATABASE_URL_FALLBACK=allow" in err
    assert "owner-pw" not in err


def test_outside_dev_the_fallback_can_be_allowed_and_then_warns(
    log_capture: Callable[..., LogCapture],
) -> None:
    cap = log_capture("INFO")
    s = Settings(  # type: ignore[call-arg]
        _env_file=None, api_keys=f"a:read:{'z' * 20}", api_database_url_fallback="allow", **PROD
    )
    create_app(s, configure_logs=False)
    (event,) = cap.named("api_db_url_fallback")
    assert event["reason"] == "unset"


def test_outside_dev_a_separate_role_starts_without_a_warning(
    log_capture: Callable[..., LogCapture],
) -> None:
    cap = log_capture("INFO")
    s = Settings(  # type: ignore[call-arg]
        _env_file=None, api_keys=f"a:read:{'z' * 20}", api_database_url=API_URL + TLS, **PROD
    )
    create_app(s, configure_logs=False)
    assert cap.named("api_db_url_fallback") == []


def test_in_dev_the_same_role_only_warns(log_capture: Callable[..., LogCapture]) -> None:
    cap = log_capture("INFO")
    create_app(
        _settings(
            api_keys=f"a:read:{'z' * 20}", database_url=OWNER_URL, api_database_url=OWNER_URL
        ),
        configure_logs=False,
    )
    (event,) = cap.named("api_db_url_fallback")
    assert event["reason"] == "same_role"


def test_the_fallback_flag_accepts_only_allow() -> None:
    assert _settings(api_database_url_fallback="").api_database_url_fallback is None
    with pytest.raises(ValidationError):
        _settings(api_database_url_fallback="yes")


def test_the_audit_grant_is_the_readmes_audit_core_group() -> None:
    from pathlib import Path

    readme = (Path(__file__).resolve().parents[2] / "README.md").read_text()
    block = readme.split("-- group audit_core:", 1)[1].split("\n", 2)[1]
    assert block == roles.GRANT_TEMPLATES[-1][1].format(role="<role>") + ";"
    assert "-- group api" not in readme  # the API's grants are not a README group


def test_the_app_loads_the_source_modules_of_the_settings_it_was_given(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi.testclient import TestClient

    from cem import main

    _urls(monkeypatch)
    seen: list[Any] = []
    monkeypatch.setattr(main, "load_sources", lambda **kw: seen.append(kw.get("modules")))
    app = create_app(_settings(ingest_source_modules="acme_a, acme_b"), configure_logs=False)
    with TestClient(app):
        pass
    assert seen == [["acme_a", "acme_b"]]


def test_the_real_uvicorn_factory_path_refuses_with_exit_2_and_no_traceback(tmp_path: Any) -> None:
    """``create_app`` runs inside uvicorn's event loop: a refusal there is a clean exit, not a
    traceback (a check in the lifespan escaped as a startup traceback)."""
    import os
    import subprocess
    import sys

    ca = tmp_path / "ca.pem"
    ca.write_text("x")
    tls = f"?sslmode=verify-full&sslrootcert={ca}"
    env = {
        **os.environ,
        "CEM_ENVIRONMENT": "prod",
        "CEM_DATABASE_URL": OWNER_URL + tls,
        "CEM_API_DATABASE_URL": API_URL + tls,
        "CEM_API_KEYS": f"a:read:{'z' * 20}",
        "REFUSE_WITH": "member of pg_maintain",
    }
    env.pop("CEM_API_DATABASE_URL_FALLBACK", None)
    done = subprocess.run(
        [sys.executable, "-m", "tests.unit._refusing_server"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 2, done.stderr
    assert "Traceback" not in done.stderr and "Traceback" not in done.stdout
    assert "error: invalid configuration" in done.stderr
    assert "(member of pg_maintain)" in done.stderr and "api-pw" not in done.stderr
