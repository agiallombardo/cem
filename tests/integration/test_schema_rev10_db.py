"""A database migrated to head equals the revision-10 draft, except for the listed, deliberate differences."""

from __future__ import annotations

import psycopg
import pytest

from tests.integration.conftest import throwaway_database
from tests.integration.rev10_catalog import (
    REFERENCE_TABLES,
    build_draft_database,
    compare,
    libpq_url,
    snapshot,
    unexpected,
)


@pytest.fixture(scope="module")
def draft_snapshot() -> dict[tuple[str, str], str]:
    with throwaway_database() as url:
        build_draft_database(url)
        return snapshot(libpq_url(url))


def test_the_draft_seeds_only_the_reference_tables_we_compare(clean_head_url: str) -> None:
    """The row comparison covers every seeded table: any other table is empty in a fresh database
    (core.audit_log excepted: the draft's own seed rows pass its audit triggers, the migration's do not)."""
    with psycopg.connect(libpq_url(clean_head_url)) as conn:
        tables = [
            r[0]
            for r in conn.execute(
                "SELECT n.nspname || '.' || c.relname FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname IN ('core', 'fin', 'landing', 'summary') AND c.relkind IN ('r', 'p') "
                "AND NOT c.relispartition ORDER BY 1"
            ).fetchall()
        ]
        full = [
            t
            for t in tables
            if t not in ("core.audit_log", "fin.audit_log")
            and conn.execute(f"SELECT EXISTS (SELECT 1 FROM {t})").fetchone()[0]  # type: ignore[arg-type,index]  # noqa: S608
        ]
    assert sorted(full) == sorted(REFERENCE_TABLES)


def test_head_equals_the_draft_except_for_the_listed_differences(
    clean_head_url: str, draft_snapshot: dict[tuple[str, str], str]
) -> None:
    migrated = snapshot(libpq_url(clean_head_url))
    diffs = compare(draft_snapshot, migrated)
    left, stale = unexpected(diffs)
    assert left == [], "differences nothing explains"
    assert stale == [], "allowlist entries that no longer differ"
