"""The lookup tables of the baseline and the example seed pack (``cem db seed example``).

CEM is a framework: a fresh database holds only the lookup rows that fit any installation, the installation-flavoured
lists are lookup tables an adopter extends (not CHECK lists), and the example pack adds sample rows, idempotently."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from alembic import command
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import create_async_engine
from typer.testing import CliRunner

from cem import cli
from cem.config import get_settings
from cem.db import seeds
from tests.integration.conftest import alembic_config, throwaway_database
from tests.integration.rev10_catalog import libpq_url

pytestmark = pytest.mark.integration

runner = CliRunner()


@pytest.fixture
def fresh_url() -> Iterator[str]:
    """A database migrated to head, with nothing else written (each test gets its own)."""
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "head")
        yield url


def _rows(url: str, query: str) -> list[tuple[object, ...]]:
    with psycopg.connect(libpq_url(url)) as conn:
        conn.execute("SET timezone = 'UTC'")
        return conn.execute(query).fetchall()  # type: ignore[arg-type]


def _seed(monkeypatch: pytest.MonkeyPatch, url: str, *args: str) -> tuple[int, str]:
    monkeypatch.setenv("CEM_ENVIRONMENT", "dev")
    monkeypatch.setenv("CEM_DATABASE_URL", url)
    monkeypatch.setenv("CEM_LOG_LEVEL", "CRITICAL")
    get_settings.cache_clear()
    try:
        r = runner.invoke(cli.app, ["db", "seed", "example", *args])
    finally:
        get_settings.cache_clear()
    return r.exit_code, r.output


def _counts(url: str) -> dict[str, int]:
    tables = ("core.team_function", "core.unit", "core.unit_conversion", "fin.cost_category")
    return {t: _rows(url, f"SELECT count(*) FROM {t}")[0][0] for t in tables}  # type: ignore[misc,dict-item]  # noqa: S608


def test_the_baseline_seeds_only_what_fits_any_installation(fresh_url: str) -> None:
    assert _rows(fresh_url, "SELECT unit_code FROM core.unit") == [("each",)]
    assert _rows(fresh_url, "SELECT code FROM core.team_function") == [("other",)]
    assert _rows(fresh_url, "SELECT count(*) FROM core.unit_conversion") == [(0,)]
    assert _rows(fresh_url, "SELECT count(*) FROM fin.cost_category") == [(0,)]
    assert _rows(fresh_url, "SELECT count(*) FROM core.source_domain") == [(8,)]


def test_the_example_pack_adds_its_rows_and_a_second_run_changes_nothing(
    fresh_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    code, out = _seed(monkeypatch, fresh_url)
    assert code == 0, out
    assert out.splitlines() == ["example: 3 files applied"]
    first = _counts(fresh_url)
    assert first == {
        "core.team_function": 6,
        "core.unit": 5,
        "core.unit_conversion": 2,
        "fin.cost_category": 6,
    }
    code, out = _seed(monkeypatch, fresh_url)
    assert code == 0, out
    assert _counts(fresh_url) == first


def test_the_example_pack_is_audited_under_the_cli_actor(
    fresh_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    code, out = _seed(monkeypatch, fresh_url, "--actor", "seeder")
    assert code == 0, out
    rows = _rows(
        fresh_url,
        "SELECT DISTINCT actor FROM core.audit_log WHERE table_name IN "
        "('core.team_function', 'core.unit_conversion')",
    )
    assert rows == [("cli/seeder",)]


def test_a_failing_file_leaves_nothing_behind(fresh_url: str, tmp_path: Path) -> None:
    (tmp_path / "010_ok.sql").write_text(
        "INSERT INTO core.team_function (code, name) VALUES ('x', 'X') ON CONFLICT DO NOTHING;\n"
    )
    (tmp_path / "020_bad.sql").write_text("INSERT INTO core.no_such_table VALUES (1);\n")

    async def go() -> None:
        engine = create_async_engine(fresh_url, connect_args={"prepare_threshold": None})
        try:
            await seeds.apply(engine, "cli/test", tmp_path)
        finally:
            await engine.dispose()

    with pytest.raises(ProgrammingError):
        asyncio.run(go())
    assert _rows(fresh_url, "SELECT code FROM core.team_function") == [("other",)]


def test_the_lookup_tables_replace_the_check_lists(fresh_url: str) -> None:
    """A domain or a team function outside the lookup is refused by a foreign key; adding a row allows it."""
    with psycopg.connect(libpq_url(fresh_url)) as conn:
        conn.execute("SET timezone = 'UTC'")
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            conn.execute(
                "INSERT INTO core.source_system (code, name, domain) VALUES ('s', 's', 'billing')"
            )
        conn.rollback()
        conn.execute("SET timezone = 'UTC'")
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            conn.execute("INSERT INTO core.team (code, name, function) VALUES ('t', 't', 'soc')")
        conn.rollback()
        conn.execute("SET timezone = 'UTC'")
        conn.execute("INSERT INTO core.source_domain (code, name) VALUES ('billing', 'Billing')")
        conn.execute(
            "INSERT INTO core.source_system (code, name, domain) VALUES ('s', 's', 'billing')"
        )
        conn.execute("INSERT INTO core.team (code, name) VALUES ('t', 't')")
        assert conn.execute("SELECT function FROM core.team WHERE code = 't'").fetchone() == (
            "other",
        )
        # a code in use cannot be deleted
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            conn.execute("DELETE FROM core.source_domain WHERE code = 'billing'")
        conn.rollback()


def test_an_offering_without_a_unit_gets_each(fresh_url: str) -> None:
    with psycopg.connect(libpq_url(fresh_url)) as conn:
        conn.execute("SET timezone = 'UTC'")
        conn.execute("INSERT INTO core.product_family (code, name) VALUES ('f', 'F')")
        conn.execute(
            "INSERT INTO core.offering (product_family_id, code, name) "
            "SELECT product_family_id, 'o', 'O' FROM core.product_family WHERE code = 'f'"
        )
        assert conn.execute(
            "SELECT default_unit_code FROM core.offering WHERE code = 'o'"
        ).fetchone() == ("each",)
        conn.rollback()


def _apply_dir(url: str, directory: Path) -> None:
    async def go() -> None:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            await seeds.apply(engine, "cli/test", directory)
        finally:
            await engine.dispose()

    asyncio.run(go())


def test_a_percent_sign_in_a_seed_row_is_stored_as_written(fresh_url: str, tmp_path: Path) -> None:
    """The driver must not read % in the file as a placeholder: '50% of labor' applies, and '%%' stays '%%'."""
    (tmp_path / "010_pct.sql").write_text(
        "INSERT INTO core.team_function (code, name) VALUES ('pct', '50% of labor'), ('pct2', '100%%') "
        "ON CONFLICT DO NOTHING;\n"
    )
    _apply_dir(fresh_url, tmp_path)
    rows = _rows(
        fresh_url, "SELECT name FROM core.team_function WHERE code LIKE 'pct%' ORDER BY code"
    )
    assert rows == [("50% of labor",), ("100%%",)]


def test_the_printed_script_applies_through_a_plain_session_on_a_non_utc_server(
    fresh_url: str, tmp_path: Path
) -> None:
    """What `--print | psql` runs: no cem session set up, a server whose time zone is not UTC."""
    (tmp_path / "010_x.sql").write_text(
        "INSERT INTO core.team_function (code, name) VALUES ('viapsql', '50% via psql') ON CONFLICT DO NOTHING;\n"
    )
    script = seeds.pack_sql(tmp_path, actor="cli/psql-test")
    with psycopg.connect(libpq_url(fresh_url), autocommit=True) as conn:
        dbname = conn.execute("SELECT current_database()").fetchone()[0]  # type: ignore[index]
        conn.execute(f"ALTER DATABASE \"{dbname}\" SET timezone = 'America/New_York'")  # type: ignore[arg-type]
    with psycopg.connect(libpq_url(fresh_url), autocommit=True) as conn:
        assert conn.execute("SHOW timezone").fetchone() == ("America/New_York",)
        conn.execute(script)  # type: ignore[arg-type]
    with psycopg.connect(libpq_url(fresh_url)) as conn:
        conn.execute("SET timezone = 'UTC'")
        assert conn.execute(
            "SELECT name FROM core.team_function WHERE code = 'viapsql'"
        ).fetchall() == [("50% via psql",)]
        assert conn.execute(
            "SELECT DISTINCT actor FROM core.audit_log WHERE table_name = 'core.team_function' "
            "AND row_pk::text LIKE '%viapsql%'"
        ).fetchall() == [("cli/psql-test",)]
