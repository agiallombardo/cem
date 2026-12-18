"""The optional TimescaleDB, pgvector and Apache AGE extensions (``cem db extensions enable``).

A hub runs on stock PostgreSQL: the baseline creates none of the three and nothing depends on them. The tests that
enable them skip, with a reason, when the server lacks them (they pass on the project's own database image).

The databases are copies of ``template0``: the TimescaleDB image already puts ``timescaledb`` and ``age`` into
``template1``, which would hide whether the migrations or the command create them."""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator

import psycopg
import pytest
from alembic import command
from sqlalchemy import make_url
from typer.testing import CliRunner

from cem import cli
from cem.config import get_settings
from cem.db import extensions
from tests.integration.conftest import alembic_config

pytestmark = pytest.mark.integration

OPTIONAL = ("timescaledb", "vector", "age")
runner = CliRunner()


def _libpq(url: str) -> str:
    return make_url(url).set(drivername="postgresql").render_as_string(hide_password=False)


@pytest.fixture(scope="session")
def server_has() -> set[str]:
    """The optional extensions this server can create right now (available, and preloaded where it must be)."""
    with psycopg.connect(_libpq(os.environ["CEM_TEST_DATABASE_URL"])) as conn:
        available = {
            r[0]
            for r in conn.execute(  # type: ignore[arg-type]
                "SELECT name FROM pg_available_extensions WHERE name = ANY(%s)", (list(OPTIONAL),)
            )
        }
        # pg_settings has no row for a role that may not read the setting (current_setting() would raise 42501)
        row = conn.execute(
            "SELECT setting FROM pg_settings WHERE name = 'shared_preload_libraries'"
        ).fetchone()
    if row is None:
        return available  # unknown: assume the server is set up
    preloaded = {p.strip().strip('"') for p in row[0].split(",")}
    return {n for n in available if n != "timescaledb" or n in preloaded}


def _need(server_has: set[str], *names: str) -> None:
    missing = [n for n in names if n not in server_has]
    if missing:
        pytest.skip(
            f"this server cannot create {', '.join(missing)} (not installed or not preloaded)"
        )


@pytest.fixture
def bare_url() -> Iterator[str]:
    """A migrated database without any extension of ours."""
    admin_url = os.environ["CEM_TEST_DATABASE_URL"]
    name = f"cem_it_{uuid.uuid4().hex[:12]}_test"
    with psycopg.connect(_libpq(admin_url), autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{name}" TEMPLATE template0')  # type: ignore[arg-type]
    url = make_url(admin_url).set(database=name).render_as_string(hide_password=False)
    try:
        command.upgrade(alembic_config(url), "head")
        yield url
    finally:
        with psycopg.connect(_libpq(admin_url), autocommit=True) as admin:
            admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')  # type: ignore[arg-type]


def _installed(url: str) -> set[str]:
    with psycopg.connect(_libpq(url)) as conn:
        rows = conn.execute(
            "SELECT extname FROM pg_extension WHERE extname = ANY(%s)", (list(OPTIONAL),)
        ).fetchall()
    return {r[0] for r in rows}


def _enable(
    monkeypatch: pytest.MonkeyPatch, url: str, *names: str
) -> tuple[int, str]:  # (exit code, output)
    monkeypatch.setenv("CEM_ENVIRONMENT", "dev")
    monkeypatch.setenv("CEM_DATABASE_URL", url)
    monkeypatch.setenv("CEM_LOG_LEVEL", "CRITICAL")
    get_settings.cache_clear()
    try:
        r = runner.invoke(cli.app, ["db", "extensions", "enable", *names])
    finally:
        get_settings.cache_clear()
    return r.exit_code, r.output


def test_a_migrated_database_has_none_of_the_optional_extensions(bare_url: str) -> None:
    """Stock PostgreSQL is enough: the schema needs only the contrib modules pg_trgm and btree_gist."""
    assert _installed(bare_url) == set()
    with psycopg.connect(_libpq(bare_url)) as conn:
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == ("b0002",)
        names = {r[0] for r in conn.execute("SELECT extname FROM pg_extension").fetchall()}
        leftovers = conn.execute(
            "SELECT count(*) FROM pg_namespace WHERE nspname = 'ag_catalog' OR nspname LIKE '\\_timescaledb%'"
        ).fetchone()
        vector_columns = conn.execute(
            "SELECT count(*) FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid "
            "WHERE t.typname = 'vector' AND a.attnum > 0 AND NOT a.attisdropped"
        ).fetchone()
    assert names == {"plpgsql", "pg_trgm", "btree_gist"}
    assert leftovers == (0,) and vector_columns == (0,)


def test_enable_creates_all_three_into_public_and_ag_catalog_and_is_idempotent(
    bare_url: str, server_has: set[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _need(server_has, *OPTIONAL)
    with psycopg.connect(_libpq(bare_url)) as conn:
        before_version = conn.execute("SELECT version_num FROM alembic_version").fetchone()
    code, out = _enable(monkeypatch, bare_url)
    assert code == 0, out
    assert out.splitlines() == ["timescaledb: enabled", "vector: enabled", "age: enabled"]
    assert _installed(bare_url) == set(OPTIONAL)
    code, out = _enable(monkeypatch, bare_url)  # again: nothing changes
    assert code == 0, out
    assert out.splitlines() == [
        "timescaledb: already enabled",
        "vector: already enabled",
        "age: already enabled",
    ]
    with psycopg.connect(_libpq(bare_url)) as conn:
        # enabled only: no graph, no hypertable, no vector column, the version untouched, the path unchanged
        assert conn.execute("SELECT count(*) FROM ag_catalog.ag_graph").fetchone() == (0,)
        assert conn.execute(
            "SELECT count(*) FROM timescaledb_information.hypertables"
        ).fetchone() == (0,)
        assert conn.execute(
            "SELECT count(*) FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid "
            "WHERE t.typname = 'vector' AND a.attnum > 0 AND NOT a.attisdropped"
        ).fetchone() == (0,)
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == before_version
        assert conn.execute("SHOW search_path").fetchone() == ('"$user", public',)
        schemas = dict(
            conn.execute(
                "SELECT extname, extnamespace::regnamespace::text FROM pg_extension "
                "WHERE extname = ANY(%s)",
                (list(OPTIONAL),),
            ).fetchall()
        )
    assert schemas == {"timescaledb": "public", "vector": "public", "age": "ag_catalog"}
    with psycopg.connect(_libpq(bare_url), autocommit=True) as conn:
        # nothing in the schema depends on them: each goes without CASCADE
        conn.execute("DROP EXTENSION age, vector, timescaledb")
    assert _installed(bare_url) == set()


def test_one_named_extension_leaves_the_others_alone(
    bare_url: str, server_has: set[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _need(server_has, "vector")
    code, out = _enable(monkeypatch, bare_url, "vector")
    assert code == 0, out
    assert out.splitlines() == ["vector: enabled"]
    assert _installed(bare_url) == {"vector"}


def test_the_extensions_go_to_public_whatever_the_search_path_says(
    bare_url: str, server_has: set[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """timescaledb cannot be moved afterwards: not into the first schema of the role's path."""
    _need(server_has, "timescaledb", "vector")
    name = make_url(bare_url).database
    with psycopg.connect(_libpq(bare_url), autocommit=True) as conn:
        conn.execute(f'ALTER DATABASE "{name}" SET search_path = core, public')  # type: ignore[arg-type]
    code, out = _enable(monkeypatch, bare_url, "timescaledb", "vector")
    assert code == 0, out
    with psycopg.connect(_libpq(bare_url)) as conn:
        schemas = dict(
            conn.execute(
                "SELECT extname, extnamespace::regnamespace::text FROM pg_extension "
                "WHERE extname IN ('timescaledb', 'vector')"
            ).fetchall()
        )
    assert schemas == {"timescaledb": "public", "vector": "public"}


def test_a_refused_extension_leaves_none(
    bare_url: str, server_has: set[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """One transaction: when age, the last one, fails after the other two were created, none stays."""
    _need(server_has, *OPTIONAL)
    with psycopg.connect(_libpq(bare_url), autocommit=True) as conn:
        conn.execute("CREATE SCHEMA ag_catalog")
        conn.execute("CREATE TYPE ag_catalog.graphid AS (x int)")
    code, _ = _enable(monkeypatch, bare_url)
    assert code == 1  # a database error, not a missing prerequisite
    assert _installed(bare_url) == set()
    with psycopg.connect(_libpq(bare_url), autocommit=True) as conn:
        conn.execute("DROP SCHEMA ag_catalog CASCADE")
    code, _ = _enable(monkeypatch, bare_url)
    assert code == 0
    assert _installed(bare_url) == set(OPTIONAL)


def test_a_server_that_lacks_one_is_told_which_and_nothing_is_created(
    bare_url: str, server_has: set[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    missing = [n for n in OPTIONAL if n not in server_has]
    if not missing:
        pytest.skip("this server can create all three extensions: nothing is missing to report")
    code, out = _enable(monkeypatch, bare_url)
    assert code == 2
    assert out.startswith("error: extension_unavailable: ")
    for name in missing:
        assert f"{name}: " in out
    assert _installed(bare_url) == set()
    assert extensions.NAMES == OPTIONAL


def test_the_server_sorts_text_linguistically(bare_url: str) -> None:
    """As Azure does, not by code point (which puts 'B' before 'a' and '_B' before 'B_')."""
    with psycopg.connect(_libpq(bare_url)) as conn:
        assert conn.execute("SELECT 'a'::text < 'B'::text").fetchone() == (True,)


def test_a_database_owner_who_is_not_a_superuser_is_not_refused_for_the_preload_setting(
    server_has: set[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """shared_preload_libraries is readable only by superusers and pg_read_all_settings: the command must not read it
    through current_setting(). The owner of a database gets timescaledb (a trusted extension) when the server has it,
    and a plain permission error (database_error [42501], exit 1) for an extension that needs a superuser."""
    _need(server_has, "timescaledb")
    admin_url = os.environ["CEM_TEST_DATABASE_URL"]
    suffix = uuid.uuid4().hex[:10]
    role, name = f"cem_owner_{suffix}", f"cem_it_{suffix}_test"
    with psycopg.connect(_libpq(admin_url), autocommit=True) as admin:
        admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'owner' NOSUPERUSER")  # type: ignore[arg-type]
        admin.execute(f'CREATE DATABASE "{name}" TEMPLATE template0 OWNER {role}')  # type: ignore[arg-type]
    try:
        url = (
            make_url(admin_url)
            .set(database=name, username=role, password="owner")
            .render_as_string(hide_password=False)
        )
        code, out = _enable(monkeypatch, url, "timescaledb")
        assert code == 0, out
        assert out.splitlines() == ["timescaledb: enabled"]
        if "vector" in server_has:
            code, out = _enable(monkeypatch, url, "vector")
            if code != 0:  # pgvector is not a trusted extension on every build
                assert code == 1 and "[42501]" in out, out
    finally:
        with psycopg.connect(_libpq(admin_url), autocommit=True) as admin:
            admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')  # type: ignore[arg-type]
            admin.execute(f"DROP ROLE IF EXISTS {role}")  # type: ignore[arg-type]
