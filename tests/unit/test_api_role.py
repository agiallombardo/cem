"""The API's own database role: the setting and its fallback, engine selection, the grant command."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from cem import cli
from cem.config import Settings, api_fallback_reason, describe_config_error, get_settings
from cem.db import engine as engines
from cem.db import roles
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


def _startup(monkeypatch: pytest.MonkeyPatch, outcome: str | Exception | None, **kw: Any) -> None:
    async def fake(_engine: object) -> str | None:
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr("cem.main.owner_like_reason", fake)
    tls = "" if kw.get("environment", "dev") == "dev" else TLS
    app = create_app(
        Settings(  # type: ignore[call-arg]
            _env_file=None,
            **{"environment": "dev", **kw},
            database_url=OWNER_URL + tls,
            api_database_url=API_URL + tls,
        ),
        configure_logs=False,
    )

    async def run() -> None:
        async with app.router.lifespan_context(app):
            pass

    asyncio.run(run())


REASONS = [
    "owner",
    "member of the owner role",
    "superuser",
    "BYPASSRLS",
    "member of pg_write_all_data",
    "member of pg_read_all_data",
]


@pytest.mark.parametrize("why", REASONS)
def test_outside_dev_an_api_role_with_owner_rights_refuses_to_start(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    log_capture: Callable[..., LogCapture],
    why: str,
) -> None:
    cap = log_capture("INFO")
    with pytest.raises(SystemExit) as stop:
        _startup(monkeypatch, why, environment="prod")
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
    _startup(monkeypatch, "superuser")
    (event,) = cap.named("api_db_url_fallback")
    assert event["level"] == "warning" and event["reason"] == "owner_rights"
    cap = log_capture("INFO")
    _startup(monkeypatch, "owner", environment="staging", api_database_url_fallback="allow")
    assert len(cap.named("api_db_url_fallback")) == 1


def test_a_plain_api_role_starts_quietly(
    monkeypatch: pytest.MonkeyPatch, log_capture: Callable[..., LogCapture]
) -> None:
    cap = log_capture("INFO")
    _startup(monkeypatch, None, environment="prod")
    assert cap.named("api_db_url_fallback") == [] and cap.named("api_role_check_skipped") == []


def test_a_failing_role_check_does_not_block_startup(
    monkeypatch: pytest.MonkeyPatch, log_capture: Callable[..., LogCapture]
) -> None:
    cap = log_capture("INFO")
    _startup(monkeypatch, ConnectionError("password=api-pw refused"), environment="prod")
    (event,) = cap.named("api_role_check_skipped")
    assert event["level"] == "warning" and "api-pw" not in cap.text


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

            class _Row:
                is_owner = False
                rolsuper = False
                rolbypassrls = False
                owner_member = False

            class _Res:
                def first(self) -> Any:
                    return _Row()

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
        ("is_owner", "the owner"),
    ],
)
def test_grant_refuses_an_owner_like_role(flag: str, message: str) -> None:
    from tests.conftest import FakeConn, FakeEngine

    conn = FakeConn([])
    seen: list[str] = []

    async def spy(statement: Any, params: Any = None) -> Any:
        seen.append(str(statement))
        row = type(
            "Row",
            (),
            {"is_owner": False, "rolsuper": False, "rolbypassrls": False, "owner_member": False},
        )()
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
