"""Migration 0009: the TimescaleDB, pgvector and Apache AGE extensions, all or none.

The databases are copies of ``template0``: the TimescaleDB image already puts ``timescaledb`` into
``template1``, which would hide whether the migration creates it."""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from alembic import command
from sqlalchemy import make_url

from tests.integration.conftest import REPO_ROOT, alembic_config

pytestmark = pytest.mark.integration


def _libpq(url: str) -> str:
    return make_url(url).set(drivername="postgresql").render_as_string(hide_password=False)


@pytest.fixture
def bare_url() -> Iterator[str]:
    """A database without any extension of ours."""
    admin_url = os.environ["CEM_TEST_DATABASE_URL"]
    name = f"cem_it_{uuid.uuid4().hex[:12]}_test"
    with psycopg.connect(_libpq(admin_url), autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{name}" TEMPLATE template0')  # type: ignore[arg-type]
    try:
        yield make_url(admin_url).set(database=name).render_as_string(hide_password=False)
    finally:
        with psycopg.connect(_libpq(admin_url), autocommit=True) as admin:
            admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')  # type: ignore[arg-type]


def _state(url: str) -> tuple[str, set[str]]:
    with psycopg.connect(_libpq(url)) as conn:
        version = conn.execute("SELECT version_num FROM alembic_version").fetchone()
        names = conn.execute(
            "SELECT extname FROM pg_extension WHERE extname IN ('timescaledb', 'vector', 'age')"
        ).fetchall()
    assert version
    return version[0], {row[0] for row in names}


def test_upgrade_creates_the_extensions(bare_url: str) -> None:
    command.upgrade(alembic_config(bare_url), "head")
    assert _state(bare_url) == ("0010", {"timescaledb", "vector", "age"})
    # enabled only: no graph, and AGE leaves the search_path alone
    with psycopg.connect(_libpq(bare_url)) as conn:
        assert conn.execute("SELECT count(*) FROM ag_catalog.ag_graph").fetchone() == (0,)
        assert conn.execute("SHOW search_path").fetchone() == ('"$user", public',)


def test_the_migration_leaves_no_session_setting_behind(bare_url: str) -> None:
    """A transaction-mode pooler hands the session to the next client."""
    command.upgrade(alembic_config(bare_url), "0008")
    sql = (Path(REPO_ROOT) / "migrations" / "sql" / "0009_extensions.sql").read_text("utf-8")
    # settings an extension adds by being loaded are new names, not changed ones
    query = "SELECT name, setting FROM pg_settings"
    with psycopg.connect(_libpq(bare_url)) as conn:
        before = dict(conn.execute(query).fetchall())
        conn.commit()
        conn.execute(sql)  # type: ignore[arg-type]
        conn.commit()
        after = dict(conn.execute(query).fetchall())
    assert {k: after[k] for k in before} == before


def test_a_refused_extension_leaves_none_and_a_rerun_finishes(bare_url: str) -> None:
    command.upgrade(alembic_config(bare_url), "0008")
    with psycopg.connect(_libpq(bare_url), autocommit=True) as conn:
        # makes CREATE EXTENSION age, the last one, fail after the other two were created
        conn.execute("CREATE SCHEMA ag_catalog")
        conn.execute("CREATE TYPE ag_catalog.graphid AS (x int)")
    with pytest.raises(psycopg.errors.DuplicateObject):
        command.upgrade(alembic_config(bare_url), "head")
    assert _state(bare_url) == ("0008", set())
    with psycopg.connect(_libpq(bare_url), autocommit=True) as conn:
        conn.execute("DROP SCHEMA ag_catalog CASCADE")
    command.upgrade(alembic_config(bare_url), "head")
    assert _state(bare_url) == ("0010", {"timescaledb", "vector", "age"})


def test_0010_applies_on_a_database_without_the_extensions(bare_url: str) -> None:
    """0009's extensions are optional for a hub: 0010 (trigger function and index) uses none of them."""
    command.upgrade(alembic_config(bare_url), "0008")
    command.stamp(
        alembic_config(bare_url), "0009"
    )  # as if 0009 was skipped on a server without them
    command.upgrade(alembic_config(bare_url), "head")
    assert _state(bare_url) == ("0010", set())
    with psycopg.connect(_libpq(bare_url)) as conn:
        assert conn.execute(
            "SELECT indisvalid FROM pg_index WHERE indexrelid = 'core.ticket_chain_identity_idx'::regclass"
        ).fetchone() == (True,)


def test_the_extensions_go_to_public_whatever_the_search_path_says(bare_url: str) -> None:
    """timescaledb cannot be moved afterwards: not into the first schema of the migration role's path."""
    command.upgrade(alembic_config(bare_url), "0008")
    name = make_url(bare_url).database
    with psycopg.connect(_libpq(bare_url), autocommit=True) as conn:
        conn.execute(f'ALTER DATABASE "{name}" SET search_path = core, public')  # type: ignore[arg-type]
    command.upgrade(alembic_config(bare_url), "head")
    with psycopg.connect(_libpq(bare_url)) as conn:
        schemas = conn.execute(
            "SELECT extname, extnamespace::regnamespace::text FROM pg_extension "
            "WHERE extname IN ('timescaledb', 'vector', 'age')"
        ).fetchall()
    assert dict(schemas) == {"timescaledb": "public", "vector": "public", "age": "ag_catalog"}


def test_the_server_sorts_text_linguistically(bare_url: str) -> None:
    """As Azure does, not by code point (which puts 'B' before 'a' and '_B' before 'B_')."""
    with psycopg.connect(_libpq(bare_url)) as conn:
        assert conn.execute("SELECT 'a'::text < 'B'::text").fetchone() == (True,)
