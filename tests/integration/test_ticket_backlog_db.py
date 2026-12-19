"""Migration b0003 (ticket backlog trigger and chained-ticket index): the upgrade from b0002 and its repair on a re-run.

The rules the trigger implements (which status-only change queues from the opened day and which only from today) are
tested against the daily rollup in ``test_rollup_db.py`` and in ``tests/schema/round6_queue.sql``; the grant it needs on
``core.norm_status`` is tested in ``test_grants_db.py``. Here: what the upgrade changes, and that it repairs itself.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

import psycopg
import pytest
from alembic import command
from alembic.util import CommandError

from tests.integration.conftest import alembic_config, throwaway_database
from tests.integration.rev10_catalog import compare, libpq_url, snapshot

pytestmark = pytest.mark.integration

INDEX = "ticket_chain_identity_idx"
_INDEX_STATE = (
    "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
    "WHERE c.relname = %s AND c.relnamespace = 'core'::regnamespace"
)


def _version(conn: psycopg.Connection[Any]) -> str:
    row = conn.execute("SELECT version_num FROM alembic_version").fetchone()  # type: ignore[arg-type]
    assert row is not None
    return str(row[0])


def _function_source(conn: psycopg.Connection[Any]) -> str:
    row = conn.execute(
        "SELECT prosrc FROM pg_proc WHERE oid = 'core.queue_ticket_rebuild()'::regprocedure"
    ).fetchone()
    assert row is not None
    return str(row[0])


def _index(conn: psycopg.Connection[Any]) -> tuple[bool, ...] | None:
    row = conn.execute(_INDEX_STATE, (INDEX,)).fetchone()  # type: ignore[arg-type]
    return None if row is None else tuple(row)


def test_the_upgrade_from_b0002_replaces_the_function_and_builds_the_index() -> None:
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "b0002")
        with psycopg.connect(libpq_url(url)) as conn:
            assert _version(conn) == "b0002"
            assert "AS o_open," not in _function_source(
                conn
            )  # the baseline's function: no status lookup
            assert _index(conn) is None
        command.upgrade(alembic_config(url), "head")
        with psycopg.connect(libpq_url(url)) as conn:
            assert _version(conn) == "b0003"
            assert "AS o_open," in _function_source(conn)
            assert _index(conn) == (True,)
            definition = conn.execute(
                "SELECT pg_get_indexdef('core.ticket_chain_identity_idx'::regclass)"
            ).fetchone()
        assert definition is not None
        assert "(source_identity_id, opened_at DESC, ticket_id DESC)" in definition[0]
        assert "WHERE (chain_depth > 0)" in definition[0]


def test_a_database_upgraded_from_b0002_equals_one_built_at_head(clean_head_url: str) -> None:
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "b0002")
        command.upgrade(alembic_config(url), "head")
        assert compare(snapshot(libpq_url(clean_head_url)), snapshot(libpq_url(url))) == []


def test_a_rerun_repairs_an_invalid_index_and_stamps_only_a_valid_one() -> None:
    """An interrupted CREATE INDEX CONCURRENTLY leaves an INVALID index of the same name, which IF NOT EXISTS would
    skip: the wrapper drops it and builds it again, and the version moves only when the index is valid."""
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "head")
        with psycopg.connect(libpq_url(url), autocommit=True) as conn:
            # what an interrupted build leaves (the test server's role is a superuser)
            conn.execute(
                "UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'core.ticket_chain_identity_idx'::regclass"
            )
            assert _index(conn) == (False,)
        command.stamp(alembic_config(url), "b0002")
        command.upgrade(alembic_config(url), "head")
        with psycopg.connect(libpq_url(url)) as conn:
            assert _version(conn) == "b0003"
            assert _index(conn) == (True,)


def test_a_missing_index_keeps_the_version_at_b0002_and_a_rerun_finishes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The final check: when the index is not there once the build step is done (dropped by another upgrader, or
    cancelled), the migration raises, the version stays at b0002 and the same command run again finishes."""
    read_text = Path.read_text

    def without_the_index(self: Path, *args: Any, **kwargs: Any) -> str:
        if self.name == "0003_ticket_chain_identity_idx.sql":
            return "SELECT 1"  # a build step that builds nothing
        return read_text(self, *args, **kwargs)

    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "b0002")
        with monkeypatch.context() as patched:
            patched.setattr(Path, "read_text", without_the_index)
            with pytest.raises(CommandError, match="0003 is not complete"):
                command.upgrade(alembic_config(url), "head")
        with psycopg.connect(libpq_url(url)) as conn:
            assert _version(conn) == "b0002"
            assert "AS o_open," in _function_source(conn)  # the function step had committed
            assert _index(conn) is None
        command.upgrade(alembic_config(url), "head")
        with psycopg.connect(libpq_url(url)) as conn:
            assert _version(conn) == "b0003"
            assert _index(conn) == (True,)


@pytest.mark.parametrize("grant", ["UPDATE ON core.ticket", "UPDATE (source_url) ON core.ticket"])
def test_the_upgrade_refuses_a_writer_without_select_on_norm_status_until_granted(
    grant: str,
) -> None:
    """The new function reads core.norm_status as the updating role: a role that can UPDATE core.ticket (the table or
    one column) without SELECT on it would fail with 42501 after the upgrade, so the upgrade names it and stops."""
    role = f"cem_it_writer_{uuid.uuid4().hex[:10]}"
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "b0002")
        with psycopg.connect(libpq_url(url), autocommit=True) as conn:
            source = _function_source(conn)
            conn.execute(f'CREATE ROLE "{role}"')  # type: ignore[arg-type]
            conn.execute(f'GRANT USAGE ON SCHEMA core TO "{role}"')  # type: ignore[arg-type]
            conn.execute(f'GRANT {grant} TO "{role}"')  # type: ignore[arg-type]
        try:
            with pytest.raises(CommandError, match=role) as info:
                command.upgrade(alembic_config(url), "head")
            assert "GRANT SELECT ON core.norm_status" in str(info.value)
            with psycopg.connect(libpq_url(url)) as conn:
                assert _version(conn) == "b0002"
                assert _function_source(conn) == source  # unchanged
                assert _index(conn) is None
            with psycopg.connect(libpq_url(url), autocommit=True) as conn:
                conn.execute(f'GRANT SELECT ON core.norm_status TO "{role}"')  # type: ignore[arg-type]
            command.upgrade(alembic_config(url), "head")
            with psycopg.connect(libpq_url(url)) as conn:
                assert _version(conn) == "b0003"
                assert _index(conn) == (True,)
        finally:
            with psycopg.connect(libpq_url(url), autocommit=True) as conn:
                conn.execute(f'DROP OWNED BY "{role}"')  # type: ignore[arg-type]
                conn.execute(f'DROP ROLE "{role}"')  # type: ignore[arg-type]
