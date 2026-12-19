"""Migration 0008 on a database that already holds data: conversions, the pre-flight and a failed or re-run upgrade."""

from __future__ import annotations

import atexit
import contextlib
import importlib.util
import os
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import alembic.util
import psycopg
import pytest
from alembic import command
from alembic.util import CommandError
from sqlalchemy import make_url

from tests.integration.conftest import REPO_ROOT, alembic_config, throwaway_database
from tests.integration.rev10_catalog import compare, libpq_url, snapshot

pytestmark = pytest.mark.integration

SEED = Path(__file__).with_name("rev10_seed.sql")
README = Path(__file__).resolve().parents[2] / "README.md"
# The repair shape the README documents for duplicate open proposals (a link is never deleted): the UPDATE
# must set all three columns, identity_link_check1 demands decided_by on a rejected link.
README_DUPLICATE_QUERY = (
    "SELECT source_identity_id, customer_id, array_agg(identity_link_id ORDER BY identity_link_id) "
    "FROM core.identity_link WHERE link_status = 'proposed' AND valid_to IS NULL "
    "GROUP BY source_identity_id, customer_id HAVING count(*) > 1;"
)
README_DUPLICATE_REPAIR = (
    "UPDATE core.identity_link SET link_status = 'rejected', decided_by = '<who>', decided_at = now() "
    "WHERE identity_link_id = ANY ('{<all ids of the group but the first>}');"
)
# Loop repair (README): the customers on a loop with their parents, and one UPDATE per kind of parent. The walk is the
# wrapper's own (CUSTOMER_WALK), so the README and the pre-flight cannot drift apart.
README_LOOP_REPAIR_SOURCE = (
    "UPDATE core.customer SET source_parent_customer_id = NULL WHERE customer_id = <customer_id>;"
)
README_LOOP_REPAIR_OVERRIDE = (
    "UPDATE core.customer SET parent_is_overridden = false, override_parent_customer_id = NULL "
    "WHERE customer_id = <customer_id>;"
)
_SESSION = (
    "SELECT set_config('TimeZone', 'UTC', true), set_config('DateStyle', 'ISO, MDY', true), "
    "set_config('cem.actor', 'test', true)"
)
# Tables the migration must leave exactly as they were (it only converts and adds queue rows).
_UNTOUCHED = (
    "core.customer",
    "core.source_system",
    "core.source_identity",
    "core.identity_link",
    "core.source_cutover",
    "core.ticket",
    "core.alert",
    "core.deal",
    "core.sold_line",
    "fin.cost_entry",
    "landing.load_batch",
    "summary.day_state",
)


def connect(url: str) -> psycopg.Connection[Any]:
    return psycopg.connect(libpq_url(url))


def begin(conn: psycopg.Connection[Any]) -> None:
    conn.execute(_SESSION)  # type: ignore[arg-type]


def one(conn: psycopg.Connection[Any], sql: str) -> Any:
    row = conn.execute(sql).fetchone()  # type: ignore[arg-type]
    assert row is not None
    return row[0]


def rows(conn: psycopg.Connection[Any], sql: str) -> list[tuple[Any, ...]]:
    return conn.execute(sql).fetchall()  # type: ignore[arg-type]


def upgrade(url: str, revision: str = "0008") -> None:
    command.upgrade(alembic_config(url), revision)


def revision_of(url: str) -> str:
    with connect(url) as conn:
        return str(one(conn, "SELECT version_num FROM alembic_version"))


def seed_0007(url: str) -> None:
    upgrade(url, "0007")
    with connect(url) as conn:
        conn.execute(SEED.read_text(encoding="utf-8"))  # type: ignore[arg-type]


@contextmanager
def seeded_0007() -> Iterator[str]:
    with throwaway_database() as url:
        seed_0007(url)
        yield url


def facts(url: str) -> dict[str, Any]:
    """What the upgrade is compared against: taken at 0007, taken again at head."""
    with connect(url) as conn:
        dumps = {
            t: one(
                conn,
                f"SELECT coalesce(string_agg(r::text, E'\\n' ORDER BY r::text), '') FROM {t} r",  # noqa: S608
            )
            for t in _UNTOUCHED
        }
        health = rows(
            conn, "SELECT source_system, health, consecutive_failures FROM landing.v_feed_health"
        )
        horizon = {
            r[0] for r in rows(conn, "SELECT partitioned_table FROM core.v_partition_horizon")
        }
        filenode = one(conn, "SELECT pg_relation_filenode('summary.rebuild_queue')")
    return {"dumps": dumps, "health": health, "horizon": horizon, "filenode": filenode}


@dataclass
class Upgraded:
    url: str
    before: dict[str, Any]
    after: dict[str, Any]


@pytest.fixture(scope="module")
def upgraded() -> Iterator[Upgraded]:
    with seeded_0007() as url:
        before = facts(url)
        upgrade(url)
        yield Upgraded(url, before, facts(url))


# ---- B: an upgrade with data -------------------------------------------------------------------


def test_revision_7_queue_rows_are_converted_and_a_rebuild_is_queued(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        got = rows(
            conn,
            "SELECT reason, scope, source_identity_id IS NULL, from_day::text, processed_at IS NULL "
            "FROM summary.rebuild_queue WHERE reason LIKE 'seed%' OR reason = 'migration 0008' "
            "ORDER BY rebuild_id",
        )
        # the identity of the row that named one
        identity_row = one(
            conn, "SELECT scope FROM summary.rebuild_queue WHERE reason = 'seed ticket identity'"
        )
    assert got == [
        ("seed ticket open", "ticket_all_day", True, "2026-01-01", True),
        ("seed ticket done", "ticket_all_day", True, "2026-01-02", False),
        ("seed alert open", "alert_all_day", True, "2026-02-01", True),
        ("seed all_sold", "all_sold", True, None, True),
        ("seed customer", "customer", True, None, True),
        ("seed ticket identity", "ticket_day", False, "2026-01-03", True),
        ("seed identity", "identity", False, None, True),
        # one full rebuild per rollup that has a complete day, from its first complete day;
        # 'building' days do not count
        ("migration 0008", "ticket_all_day", True, "2026-01-03", True),
        ("migration 0008", "alert_all_day", True, "2026-02-01", True),
        ("migration 0008", "all_sold", True, "2026-02-10", True),
    ]
    assert identity_row == "ticket_day"


def test_queue_rows_get_the_migrations_transaction_id_without_a_table_rewrite(
    upgraded: Upgraded,
) -> None:
    assert upgraded.after["filenode"] == upgraded.before["filenode"]
    with connect(upgraded.url) as conn:
        xids = rows(
            conn,
            "SELECT DISTINCT queued_xid::text FROM summary.rebuild_queue WHERE reason LIKE 'seed%'",
        )
    assert len(xids) == 1


def test_cutover_windows_are_computed_and_agree_with_the_cutover_rows(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        assert one(conn, "SELECT count(*) FROM core.cutover_identity_window") > 0
        assert rows(conn, "SELECT * FROM core.v_cutover_window_drift") == []


def test_every_constraint_is_validated_and_every_index_is_valid(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        not_valid = rows(
            conn,
            "SELECT conrelid::regclass::text, conname FROM pg_constraint "
            "WHERE NOT convalidated AND connamespace IN "
            "('core'::regnamespace, 'fin'::regnamespace, 'landing'::regnamespace, 'summary'::regnamespace)",
        )
        bad_indexes = rows(
            conn,
            "SELECT indexrelid::regclass::text FROM pg_index WHERE NOT indisvalid OR NOT indisready",
        )
    assert not_valid == []
    assert bad_indexes == []


def test_one_upgrade_from_0006_to_head_runs_0007_then_0008_then_0009_then_0010() -> None:
    """The combined run the runbooks tell nobody to do, but a bare ``cem db upgrade`` is: 0007's index over
    duplicate open rejects, then 0008, 0009 and 0010, in one call."""
    with throwaway_database() as url:
        upgrade(url, "0006")
        with connect(url) as conn:
            conn.execute(SEED.read_text(encoding="utf-8"))  # type: ignore[arg-type]
            system_id = one(conn, "SELECT min(source_system_id) FROM core.source_system")
            for _ in range(3):  # three open rejects of one key: 0007 resolves two
                conn.execute(
                    "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason) "
                    "VALUES (%s, 'account', 'dup', 'r')",
                    (system_id,),
                )
        upgrade(url, "head")
        assert revision_of(url) == "0010"
        with connect(url) as conn:
            index_states = rows(
                conn,
                "SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                "WHERE c.relname = 'rejected_row_open_key_idx' OR c.relname IN "
                "('identity_link_open_proposal_uq', 'source_identity_sfkey_idx', "
                "'rebuild_queue_scope_day_idx', 'rebuild_queue_done_idx', 'rebuild_queue_identity_idx', "
                "'rebuild_queue_customer_idx', 'load_batch_success_idx')",
            )
            open_dups = one(
                conn,
                "SELECT count(*) FROM landing.rejected_row "
                "WHERE source_key = 'dup' AND resolved_at IS NULL",
            )
            invalid = rows(
                conn, "SELECT indexrelid::regclass::text FROM pg_index WHERE NOT indisvalid"
            )
        assert len(index_states) == 8
        assert all(valid for _, valid in index_states)
        assert invalid == []
        assert open_dups == 1


def test_a_combined_run_that_fails_in_0008_keeps_0007_and_finishes_on_the_next_run() -> None:
    """A bare upgrade from 0006 whose 0008 pre-flight refuses a row: 0007 committed on its own (one transaction
    per migration), the version reads 0007, and the next run goes on to 0008."""
    with throwaway_database() as url:
        upgrade(url, "0006")
        with connect(url) as conn:
            conn.execute(SEED.read_text(encoding="utf-8"))  # type: ignore[arg-type]
            system_id = one(conn, "SELECT min(source_system_id) FROM core.source_system")
            for _ in range(3):
                conn.execute(
                    "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason) "
                    "VALUES (%s, 'account', 'dup', 'r')",
                    (system_id,),
                )
            conn.execute(
                "UPDATE core.ticket SET source_url = 'ftp://host/x' WHERE source_key = 'T-100'"
            )
        with pytest.raises(CommandError, match=r"0008 pre-flight: core\.ticket\.source_url"):
            upgrade(url, "head")
        assert revision_of(url) == "0007"
        with connect(url) as conn:
            index_valid = one(
                conn,
                "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                "WHERE c.relname = 'rejected_row_open_key_idx'",
            )
            open_dups = one(
                conn,
                "SELECT count(*) FROM landing.rejected_row "
                "WHERE source_key = 'dup' AND resolved_at IS NULL",
            )
        assert index_valid is True
        assert open_dups == 1
        assert _no_0008_object(url)
        with connect(url) as conn:
            conn.execute(
                "UPDATE core.ticket SET source_url = 'https://old.example/T-100' "
                "WHERE source_key = 'T-100'"
            )
        upgrade(url, "head")
        assert revision_of(url) == "0010"


def test_existing_rows_are_untouched(upgraded: Upgraded) -> None:
    assert upgraded.after["dumps"] == upgraded.before["dumps"]


def test_a_failed_backfill_no_longer_counts_against_a_feed(upgraded: Upgraded) -> None:
    assert upgraded.before["health"] == [("s_crm", "failing", 1)]
    assert upgraded.after["health"] == [("s_crm", "healthy", 0)]


def test_the_partition_horizon_lists_range_partitioned_tables_only(upgraded: Upgraded) -> None:
    # landing.shadow_record is partitioned by LIST and has no year partitions: the draft's view would list it
    # (count 0, below_minimum) as soon as the view enumerates every partitioned table.
    with connect(upgraded.url) as conn:
        strategy = one(
            conn,
            "SELECT partstrat FROM pg_partitioned_table WHERE partrelid = 'landing.shadow_record'::regclass",
        )
    assert strategy == "l"
    assert "landing.shadow_record" not in upgraded.after["horizon"]
    assert upgraded.after["horizon"] == {
        "core.alert",
        "core.alert_step",
        "core.journey_event",
        "core.measure_daily",
        "landing.source_record",
    }


def test_every_table_and_partition_still_has_the_utc_guard(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        assert rows(conn, "SELECT * FROM core.v_missing_utc_guard") == []


def test_merge_customer_works_after_the_upgrade(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        begin(conn)
        conn.execute(
            "INSERT INTO core.customer (display_name) VALUES ('Merge from'), ('Merge into')"
        )
        # the same identity proposed to both: after the merge one open proposal remains
        conn.execute(
            "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status) "
            "SELECT i.source_identity_id, c.customer_id, 'name_suggested', 0.4, 'proposed' "
            "FROM core.source_identity i JOIN core.source_system s USING (source_system_id), core.customer c "
            "WHERE s.code = 's_crm' AND i.source_key = 'A1' AND c.display_name IN ('Merge from', 'Merge into')"
        )
        conn.execute(
            "SELECT core.merge_customer((SELECT customer_id FROM core.customer WHERE display_name = 'Merge from'), "
            "(SELECT customer_id FROM core.customer WHERE display_name = 'Merge into'), 'test')"
        )
        merged_into = one(
            conn,
            "SELECT merged_into_customer_id = (SELECT customer_id FROM core.customer WHERE display_name = 'Merge into') "
            "FROM core.customer WHERE display_name = 'Merge from'",
        )
        proposals = one(
            conn,
            "SELECT count(*) FROM core.identity_link l JOIN core.customer c USING (customer_id) "
            "WHERE l.link_status = 'proposed' AND l.valid_to IS NULL AND c.display_name IN ('Merge from', 'Merge into')",
        )
        conn.rollback()
    assert merged_into is True
    assert proposals == 1


def test_claim_rebuild_hands_out_the_queue_once(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        begin(conn)
        first = rows(conn, "SELECT scope FROM summary.claim_rebuild()")
        second = rows(conn, "SELECT scope FROM summary.claim_rebuild()")
        conn.rollback()
    scopes = {r[0] for r in first}
    assert {"ticket_all_day", "alert_all_day", "all_sold", "identity", "customer"} <= scopes
    assert second == []


def test_a_new_non_http_url_is_refused(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        begin(conn)
        with pytest.raises(psycopg.errors.CheckViolation, match="ticket_source_url_check"):
            conn.execute(
                "INSERT INTO core.ticket (source_system_id, source_key, source_url, opened_at) "
                "SELECT source_system_id, 'T-ftp', 'ftp://example/x', now() FROM core.source_system LIMIT 1"
            )
        conn.rollback()


def test_an_alert_written_into_a_partition_queues_a_rebuild(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        begin(conn)
        conn.execute(
            "INSERT INTO core.alert_2026 (received_at, source_system_id, source_key, source_identity_id) "
            "SELECT '2026-07-01', s.source_system_id, 'AL-direct', i.source_identity_id "
            "FROM core.source_system s JOIN core.source_identity i USING (source_system_id) "
            "WHERE s.code = 's_crm' AND i.source_key = 'A1'"
        )
        queued = one(
            conn,
            "SELECT count(*) FROM summary.rebuild_queue WHERE reason = 'alert insert' "
            "AND queued_xid = pg_current_xact_id()",
        )
        conn.rollback()
    assert queued == 1


def test_the_old_objects_are_gone_and_the_new_deal_quantity_is_the_one_used(
    upgraded: Upgraded,
) -> None:
    with connect(upgraded.url) as conn:
        gone = rows(
            conn,
            "SELECT p.oid::regprocedure::text FROM pg_proc p WHERE p.pronamespace = 'core'::regnamespace "
            "AND p.proname IN ('cutover_window', 'ticket_chain_head', 'ticket_effective_parent') "
            "OR p.oid::regprocedure::text = 'core.deal_quantity(text,numeric,numeric,numeric)'",
        )
        views = rows(conn, "SELECT to_regclass('core.v_cutover_identity')")
        used = rows(
            conn,
            "SELECT DISTINCT p.oid::regprocedure::text FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid "
            "JOIN pg_proc p ON p.oid = d.refobjid "
            "WHERE d.classid = 'pg_rewrite'::regclass AND p.proname = 'deal_quantity' "
            "AND r.ev_class = 'core.v_deal_offering'::regclass",
        )
        trigger = rows(
            conn,
            "SELECT 1 FROM pg_trigger WHERE tgname = 'identity_link_rebuild' AND NOT tgisinternal",
        )
    assert gone == []
    assert views == [(None,)]
    assert used == [("core.deal_quantity(text,numeric,numeric,numeric,numeric,numeric)",)]
    assert trigger == []


# ---- C: rows the new checks would refuse ---------------------------------------------------------


def _break_0007_rows(url: str) -> None:
    with connect(url) as conn:
        begin(conn)
        conn.execute(
            "UPDATE core.ticket SET source_url = 'ftp://host/SECRETCANARY' WHERE source_key = 'T-100'"
        )
        conn.execute("UPDATE core.alert SET source_url = 'file:///SECRETCANARY2'")
        conn.execute(
            "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status) "
            "SELECT source_identity_id, customer_id, 'name_suggested', 0.2, 'proposed' FROM core.identity_link "
            "WHERE link_status = 'proposed'"
        )
        conn.execute(
            "INSERT INTO summary.rebuild_queue (scope, source_identity_id, reason) "
            "SELECT 'all_sold', min(source_identity_id), 'bad all_sold' FROM core.source_identity"
        )
        conn.commit()


def readme_repair_duplicate_proposals(conn: psycopg.Connection[Any]) -> int:
    """Run the README's duplicate-proposal query and repair statement (all but the first id of each group)."""
    text_ = README.read_text(encoding="utf-8")
    assert README_DUPLICATE_QUERY in text_
    assert README_DUPLICATE_REPAIR in text_
    groups = rows(conn, README_DUPLICATE_QUERY)
    for _identity, _customer, ids in groups:
        statement = README_DUPLICATE_REPAIR.replace("<who>", "test").replace(
            "{<all ids of the group but the first>}", "{" + ",".join(str(i) for i in ids[1:]) + "}"
        )
        conn.execute(statement)  # type: ignore[arg-type]
    return len(groups)


def _repair_0007_rows(url: str) -> None:
    with connect(url) as conn:
        begin(conn)
        conn.execute(
            "UPDATE core.ticket SET source_url = 'https://old.example/T-100' WHERE source_key = 'T-100'"
        )
        conn.execute("UPDATE core.alert SET source_url = 'https://old.example/AL-1'")
        assert readme_repair_duplicate_proposals(conn) == 2
        conn.execute("DELETE FROM summary.rebuild_queue WHERE reason = 'bad all_sold'")
        conn.commit()


def _no_0008_object(url: str) -> bool:
    with connect(url) as conn:
        return bool(
            one(
                conn,
                "SELECT to_regclass('core.cutover_identity_window') IS NULL "
                "AND NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'summary.rebuild_queue'::regclass "
                "AND attname = 'queued_xid' AND NOT attisdropped) "
                "AND to_regclass('core.identity_link_open_proposal_uq') IS NULL",
            )
        )


def test_the_preflight_reports_every_problem_at_once_and_changes_nothing() -> None:
    with seeded_0007() as url:
        _break_0007_rows(url)
        with pytest.raises(CommandError) as caught:
            upgrade(url)
        message = str(caught.value)
        assert message.startswith("0008 pre-flight: ")
        assert "core.ticket.source_url: 1 row(s)" in message
        assert "core.alert.source_url: 1 row(s)" in message
        assert "summary.rebuild_queue: 1 row(s)" in message
        assert "core.identity_link: 2 group(s) of duplicate open proposals" in message
        assert "README 'Deploying migrations'" in message
        assert "SECRETCANARY" not in message
        assert revision_of(url) == "0007"
        assert _no_0008_object(url)
        _repair_0007_rows(url)
        upgrade(url)
        assert revision_of(url) == "0008"


# ---- D: a failure after the file committed, and re-runs ------------------------------------------


@pytest.fixture
def no_preflight(monkeypatch: pytest.MonkeyPatch) -> None:
    """Alembic loads the version file itself, so patch the loader: the module comes back with its
    pre-flight replaced (the wrapper looks `_preflight` up when `upgrade` runs)."""
    original = alembic.util.load_python_file

    def load(dir_: str, filename: str) -> Any:
        module = original(dir_, filename)
        if filename.startswith("0008_"):
            module._preflight = lambda: None
        return module

    monkeypatch.setattr(alembic.util, "load_python_file", load)


_CLEAN_0008: dict[str, str] = {}
_CLOSE_AT_EXIT = contextlib.ExitStack()
atexit.register(_CLOSE_AT_EXIT.close)


def _clean_0008_url() -> str:
    """A database migrated to 0008 only (built once per process, dropped at exit): what the runbook's stopping
    point has to equal before 0010 runs. The locks tests call ``_equals_a_clean_head`` too, so no fixture."""
    if "url" not in _CLEAN_0008:
        url = _CLOSE_AT_EXIT.enter_context(throwaway_database())
        upgrade(url, "0008")
        _CLEAN_0008["url"] = url
    return _CLEAN_0008["url"]


def _equals_a_clean_head(url: str, clean_head_url: str) -> None:
    """The database the runbook stopped at (0008, or head already) has what a clean one has at 0008 BEFORE it
    goes on (0010 replaces queue_ticket_rebuild, so comparing only at head could hide a wrong 0008 state), then
    goes on to head and has what a clean head has: 0009's extensions are not in the snapshot, 0010's function
    and index are."""
    if revision_of(url) == "0008":
        assert compare(snapshot(libpq_url(_clean_0008_url())), snapshot(libpq_url(url))) == []
    upgrade(url, "head")
    assert compare(snapshot(libpq_url(clean_head_url)), snapshot(libpq_url(url))) == []


def test_a_bad_url_fails_validation_after_the_file_committed_and_a_rerun_finishes(
    clean_head_url: str, no_preflight: None
) -> None:
    with seeded_0007() as url:
        with connect(url) as conn:
            begin(conn)
            conn.execute(
                "UPDATE core.ticket SET source_url = 'ftp://host/x' WHERE source_key = 'T-100'"
            )
            conn.commit()
        with pytest.raises(Exception, match="ticket_source_url_check"):
            upgrade(url)
        assert revision_of(url) == "0007"  # alembic stays; the file's objects are there
        with connect(url) as conn:
            assert (
                one(conn, "SELECT to_regclass('core.cutover_identity_window') IS NOT NULL") is True
            )
            assert one(
                conn,
                "SELECT NOT convalidated FROM pg_constraint WHERE conname = 'ticket_source_url_check' "
                "AND conrelid = 'core.ticket'::regclass",
            )
            begin(conn)
            conn.execute(
                "UPDATE core.ticket SET source_url = 'https://old.example/T-100' WHERE source_key = 'T-100'"
            )
            conn.commit()
        upgrade(url)
        assert revision_of(url) == "0008"
        _equals_a_clean_head(url, clean_head_url)


def test_a_duplicate_proposal_fails_the_index_build_and_leaves_no_invalid_index(
    clean_head_url: str, no_preflight: None
) -> None:
    with seeded_0007() as url:
        with connect(url) as conn:
            begin(conn)
            conn.execute(
                "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status) "
                "SELECT source_identity_id, customer_id, 'name_suggested', 0.2, 'proposed' FROM core.identity_link "
                "WHERE link_status = 'proposed' LIMIT 1"
            )
            conn.commit()
        with pytest.raises(Exception, match="could not create unique index"):
            upgrade(url)
        assert revision_of(url) == "0007"
        assert _no_0008_object(url)
        with connect(url) as conn:
            assert (
                rows(conn, "SELECT indexrelid::regclass::text FROM pg_index WHERE NOT indisvalid")
                == []
            )
            begin(conn)
            assert readme_repair_duplicate_proposals(conn) == 1
            conn.commit()
        upgrade(url)
        assert revision_of(url) == "0008"
        _equals_a_clean_head(url, clean_head_url)


def test_a_lock_held_by_another_session_stops_the_file_before_it_changes_anything(
    clean_head_url: str,
) -> None:
    with seeded_0007() as url:
        holder = connect(url)
        try:
            holder.execute(
                "LOCK TABLE core.ticket IN ACCESS SHARE MODE"
            )  # conflicts with ACCESS EXCLUSIVE
            with pytest.raises(psycopg.errors.LockNotAvailable):
                upgrade(url)
        finally:
            holder.rollback()
            holder.close()
        assert revision_of(url) == "0007"
        with connect(url) as conn:
            assert one(conn, "SELECT to_regclass('core.cutover_identity_window') IS NULL") is True
            assert one(
                conn,
                "SELECT NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'summary.rebuild_queue'::regclass "
                "AND attname = 'queued_xid' AND NOT attisdropped)",
            )
        upgrade(url)
        assert revision_of(url) == "0008"
        _equals_a_clean_head(url, clean_head_url)


def test_a_failure_inside_the_file_rolls_the_whole_file_back(
    clean_head_url: str, no_preflight: None
) -> None:
    """The file runs in the migration's one transaction: a dependent view that blocks DROP VIEW (no
    CASCADE) stops it halfway, and the column added at its start is gone again. (The pre-flight names such a view
    first, see below: it is replaced here by a no-op, as when the object appears after the pre-flight.)"""
    with seeded_0007() as url:
        with connect(url) as conn:
            conn.execute("CREATE VIEW public.blocker AS SELECT * FROM core.v_deal_offering")
            conn.commit()
        with pytest.raises(psycopg.errors.DependentObjectsStillExist):
            upgrade(url)
        assert revision_of(url) == "0007"
        with connect(url) as conn:
            assert one(
                conn,
                "SELECT NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'summary.rebuild_queue'::regclass "
                "AND attname = 'queued_xid' AND NOT attisdropped)",
            )
            assert one(conn, "SELECT to_regclass('core.cutover_identity_window') IS NULL") is True
            conn.execute("DROP VIEW public.blocker")
            conn.commit()
        upgrade(url)
        _equals_a_clean_head(url, clean_head_url)


def test_a_writer_that_arrives_between_the_preflight_and_the_validation_is_caught(
    clean_head_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The real race: the pre-flight passes, then another session writes a bad URL (the NOT VALID check is
    not there yet while the unique index builds), and VALIDATE refuses it. Re-run after the repair."""
    original = alembic.util.load_python_file
    fired = threading.Event()

    with seeded_0007() as url:

        def load(dir_: str, filename: str) -> Any:
            module = original(dir_, filename)
            if filename.startswith("0008_"):
                real_preflight = module._preflight

                def preflight_then_write() -> None:
                    real_preflight()
                    # another session, committed right after the pre-flight read
                    with connect(url) as other:
                        begin(other)
                        other.execute(
                            "UPDATE core.ticket SET source_url = 'ftp://late/x' WHERE source_key = 'T-100'"
                        )
                        other.commit()
                    fired.set()

                module._preflight = preflight_then_write
            return module

        monkeypatch.setattr(alembic.util, "load_python_file", load)
        with pytest.raises(Exception, match="ticket_source_url_check"):
            upgrade(url)
        assert fired.is_set()
        assert revision_of(url) == "0007"
        monkeypatch.undo()
        with connect(url) as conn:
            begin(conn)
            conn.execute(
                "UPDATE core.ticket SET source_url = 'https://old.example/T-100' WHERE source_key = 'T-100'"
            )
            conn.commit()
        upgrade(url)
        _equals_a_clean_head(url, clean_head_url)


# ---- more pre-flight predicates, a re-run, the half state ----------------------------------------


def _wrapper() -> Any:
    spec = importlib.util.spec_from_file_location(
        "mig0008_rev10",
        Path(__file__).resolve().parents[2] / "migrations/versions/0008_schema_rev10.py",
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


README_LOOP_QUERY = (
    _wrapper().CUSTOMER_WALK  # noqa: S608
    + "SELECT c.customer_id, c.merged_into_customer_id, c.parent_is_overridden, c.source_parent_customer_id, "
    "c.override_parent_customer_id, c.parent_customer_id FROM core.customer c "
    "WHERE c.customer_id IN (SELECT start_id FROM walk WHERE customer_id = start_id) ORDER BY c.customer_id;"
)


def test_the_windows_are_filled_directly_without_per_identity_rebuild_rows(
    upgraded: Upgraded,
) -> None:
    with connect(upgraded.url) as conn:
        assert one(conn, "SELECT count(*) FROM core.cutover_identity_window") > 0
        assert rows(conn, "SELECT * FROM core.v_cutover_window_drift") == []
        assert (
            one(
                conn,
                "SELECT count(*) FROM summary.rebuild_queue WHERE reason LIKE 'cut-over windows changed%'",
            )
            == 0
        )


def test_a_rerun_adds_one_rebuild_row_per_scope_at_most_and_changes_no_converted_row(
    clean_head_url: str,
) -> None:
    with seeded_0007() as url:
        upgrade(url)
        with connect(url) as conn:
            before = rows(conn, "SELECT r::text FROM summary.rebuild_queue r ORDER BY rebuild_id")
        command.stamp(alembic_config(url), "0007")
        assert revision_of(url) == "0007"
        upgrade(url)  # the file and the index steps run again
        assert revision_of(url) == "0008"
        with connect(url) as conn:
            after = rows(conn, "SELECT r::text FROM summary.rebuild_queue r ORDER BY rebuild_id")
            per_scope = rows(
                conn,
                "SELECT scope, count(*) FROM summary.rebuild_queue "
                "WHERE reason = 'migration 0008' AND processed_at IS NULL GROUP BY 1 ORDER BY 1",
            )
            assert rows(conn, "SELECT * FROM core.v_cutover_window_drift") == []
        assert per_scope == [("alert_all_day", 1), ("all_sold", 1), ("ticket_all_day", 1)]
        assert after == before  # nothing added, nothing converted twice, queued_xid unchanged
        _equals_a_clean_head(url, clean_head_url)


@pytest.mark.parametrize("scope", ["ticket_day", "alert_day"])
def test_the_preflight_refuses_a_customer_only_day_row_and_ignores_an_ended_duplicate_proposal(
    scope: str,
) -> None:
    with seeded_0007() as url, connect(url) as conn:
        begin(conn)
        conn.execute(
            "INSERT INTO summary.rebuild_queue (scope, customer_id, from_day, reason) "
            "SELECT %s, min(customer_id), '2026-01-01', 'customer only' FROM core.customer",
            (scope,),
        )
        # an ENDED second proposal for one (identity, customer): the unique index ignores it
        conn.execute(
            "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, "
            "link_status, valid_from, valid_to) "
            "SELECT source_identity_id, customer_id, 'name_suggested', 0.2, 'proposed', "
            "'2025-01-01', '2025-02-01' FROM core.identity_link WHERE link_status = 'proposed' LIMIT 1"
        )
        conn.commit()
        with pytest.raises(CommandError) as caught:
            upgrade(url)
        message = str(caught.value)
        assert "summary.rebuild_queue: 1 row(s)" in message
        assert "identity_link" not in message
        assert revision_of(url) == "0007"
        begin(conn)
        conn.execute("DELETE FROM summary.rebuild_queue WHERE reason = 'customer only'")
        conn.commit()
        upgrade(url)
        assert revision_of(url) == "0008"


def _customer_ids(conn: psycopg.Connection[Any], *names: str) -> list[int]:
    ids = {
        r[0]: r[1]
        for r in rows(
            conn,
            "SELECT display_name, customer_id FROM core.customer WHERE display_name LIKE 'Loop %'",
        )
    }
    return [ids[n] for n in names]


def _make_loop(conn: psycopg.Connection[Any], kind: str) -> int:
    """Create customers that sit on a loop, with the user triggers off (they refuse loops). Returns the number of
    customers on the loop (a tail leading into it does not count)."""
    begin(conn)
    names = ["Loop A", "Loop B", "Loop C", "Loop T"]
    for n in names:
        conn.execute("INSERT INTO core.customer (display_name) VALUES (%s)", (n,))
    a, b, c, t = _customer_ids(conn, *names)
    conn.execute("ALTER TABLE core.customer DISABLE TRIGGER USER")
    source = "UPDATE core.customer SET source_parent_customer_id = %s, parent_customer_id = %s WHERE customer_id = %s"
    override = (
        "UPDATE core.customer SET parent_is_overridden = true, override_parent_customer_id = %s, "
        "parent_override_origin = 'steward', parent_customer_id = %s WHERE customer_id = %s"
    )
    if kind == "source":
        conn.execute(source, (b, b, a))
        conn.execute(source, (a, a, b))
        size = 2
    elif kind == "override":
        conn.execute(override, (b, b, a))
        conn.execute(override, (a, a, b))
        size = 2
    elif (
        kind == "mixed"
    ):  # a was merged into b (and has a parent t, which the merge outranks), b's parent is a
        conn.execute(
            "UPDATE core.customer SET merged_into_customer_id = %s WHERE customer_id = %s", (b, a)
        )
        conn.execute(source, (t, t, a))
        conn.execute(source, (a, a, b))
        size = 2
    else:  # three customers on a loop, one more that only leads into it
        conn.execute(source, (b, b, a))
        conn.execute(source, (c, c, b))
        conn.execute(source, (a, a, c))
        conn.execute(source, (a, a, t))
        size = 3
    conn.execute("ALTER TABLE core.customer ENABLE TRIGGER USER")
    conn.commit()
    return size


@pytest.mark.parametrize("kind", ["source", "override", "mixed", "tail"])
def test_a_customer_loop_stops_the_preflight_and_the_readme_query_and_repair_clear_it(
    kind: str,
) -> None:
    with seeded_0007() as url, connect(url) as conn:
        text_ = README.read_text(encoding="utf-8")
        assert README_LOOP_QUERY in text_
        assert README_LOOP_REPAIR_SOURCE in text_
        assert README_LOOP_REPAIR_OVERRIDE in text_
        size = _make_loop(conn, kind)
        members = rows(conn, README_LOOP_QUERY)  # ends: a cycle does not run forever
        assert len(members) == size  # the tail customer leads into the loop and is not on it
        with pytest.raises(CommandError) as caught:
            upgrade(url)
        assert (
            f"core.customer: {size} customer(s) on a loop of merged_into_customer_id / parent_customer_id"
            in str(caught.value)
        )
        assert revision_of(url) == "0007"
        begin(conn)
        # the README: pick a member that is not merged; overridden: clear the override, otherwise clear the source parent
        member = next(m for m in members if m[1] is None)
        statement = README_LOOP_REPAIR_OVERRIDE if member[2] else README_LOOP_REPAIR_SOURCE
        conn.execute(statement.replace("<customer_id>", str(member[0])))  # type: ignore[arg-type]
        conn.commit()
        assert rows(conn, README_LOOP_QUERY) == []
        upgrade(url)
        assert revision_of(url) == "0008"


def test_the_source_parent_repair_changes_nothing_for_an_overridden_or_a_merged_member() -> None:
    """Why the README says which statement fits which member: the old statement ran and reported UPDATE 1."""
    for kind, column in (("override", 0), ("mixed", 0)):
        with seeded_0007() as url, connect(url) as conn:
            _make_loop(conn, kind)
            members = rows(conn, README_LOOP_QUERY)
            begin(conn)
            conn.execute(
                README_LOOP_REPAIR_SOURCE.replace("<customer_id>", str(members[column][0]))  # type: ignore[arg-type]
            )
            conn.commit()
            assert len(rows(conn, README_LOOP_QUERY)) == 2


def test_the_loop_walk_is_bounded_and_ends_on_a_long_chain_and_a_loop_of_41() -> None:
    """The walk stops after 41 steps (it holds no path): a chain of 2,000 customers ends, and a loop of 41
    customers is found while one of 42 is beyond the bound."""
    with seeded_0007() as url, connect(url) as conn:
        begin(conn)
        conn.execute("ALTER TABLE core.customer DISABLE TRIGGER USER")
        for loop_size, expected in ((41, 41), (42, 0)):
            conn.execute("DELETE FROM core.customer WHERE display_name LIKE 'Loop %'")
            conn.execute(
                "INSERT INTO core.customer (display_name) SELECT 'Loop ' || g FROM generate_series(1, %s) g",
                (loop_size,),
            )
            conn.execute(
                "WITH l AS (SELECT min(customer_id) AS lo, max(customer_id) AS hi FROM core.customer "
                "WHERE display_name LIKE 'Loop %') "
                "UPDATE core.customer c SET source_parent_customer_id = CASE WHEN c.customer_id = l.lo THEN l.hi "
                "ELSE c.customer_id - 1 END, parent_customer_id = CASE WHEN c.customer_id = l.lo THEN l.hi "
                "ELSE c.customer_id - 1 END FROM l WHERE c.display_name LIKE 'Loop %'"
            )
            assert one(conn, _wrapper().CUSTOMER_LOOP_SQL) == expected
        conn.execute("DELETE FROM core.customer WHERE display_name LIKE 'Loop %'")
        conn.execute(
            "INSERT INTO core.customer (display_name) SELECT 'Loop ' || g FROM generate_series(1, 2000) g"
        )
        conn.execute(
            "UPDATE core.customer SET merged_into_customer_id = customer_id + 1 WHERE display_name LIKE 'Loop %' "
            "AND display_name <> 'Loop 2000'"
        )
        assert one(conn, _wrapper().CUSTOMER_LOOP_SQL) == 0
        conn.rollback()


def test_in_the_half_state_the_old_merge_fails_when_both_customers_hold_the_same_proposal() -> None:
    """README / header: 0007 plus identity_link_open_proposal_uq (the file has not run yet)."""
    with seeded_0007() as url, connect(url) as conn:
        conn.autocommit = True
        conn.execute(
            "CREATE UNIQUE INDEX identity_link_open_proposal_uq ON core.identity_link "
            "(source_identity_id, customer_id) WHERE link_status = 'proposed' AND valid_to IS NULL"
        )
        conn.autocommit = False
        begin(conn)
        conn.execute(
            "INSERT INTO core.customer (display_name) VALUES ('Merge from'), ('Merge into')"
        )
        conn.execute(
            "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status) "
            "SELECT i.source_identity_id, c.customer_id, 'name_suggested', 0.4, 'proposed' "
            "FROM core.source_identity i JOIN core.source_system s USING (source_system_id), core.customer c "
            "WHERE s.code = 's_crm' AND i.source_key = 'A1' AND c.display_name IN ('Merge from', 'Merge into')"
        )
        with pytest.raises(psycopg.errors.UniqueViolation):
            conn.execute(
                "SELECT core.merge_customer((SELECT customer_id FROM core.customer WHERE display_name = 'Merge from'), "
                "(SELECT customer_id FROM core.customer WHERE display_name = 'Merge into'), 'test')"
            )
        conn.rollback()
        upgrade(url)  # the re-run of the whole upgrade finishes it
        assert revision_of(url) == "0008"


def test_feed_health_counts_only_failures_that_are_not_backfills_and_that_follow_the_last_success(
    upgraded: Upgraded,
) -> None:
    """Values, not text: a feed that never succeeded with one failed delta and one failed backfill reports 1;
    a feed with a success followed by two failed deltas reports 2."""
    with connect(upgraded.url) as conn:
        begin(conn)
        conn.execute(
            "INSERT INTO core.source_system (code, name, domain) VALUES "
            "('s_never', 'Never', 'crm'), ('s_after', 'After', 'crm')"
        )
        conn.execute(
            "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, expected_interval, late_after) "
            "SELECT source_system_id, 'account', 'f', 'landing', interval '1 day', interval '2 days' "
            "FROM core.source_system WHERE code IN ('s_never', 's_after')"
        )
        conn.execute(
            "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, started_at, finished_at, rows_received) "
            "SELECT s.source_system_id, 'account', v.kind, v.status, now() - v.ago, now() - v.ago + interval '1 minute', 1 "
            "FROM core.source_system s JOIN (VALUES "
            "('s_never', 'delta', 'failed', interval '5 hours'), ('s_never', 'backfill', 'failed', interval '4 hours'), "
            "('s_after', 'delta', 'succeeded', interval '6 hours'), ('s_after', 'delta', 'failed', interval '5 hours'), "
            "('s_after', 'delta', 'failed', interval '4 hours'), ('s_after', 'backfill', 'failed', interval '3 hours')"
            ") v(code, kind, status, ago) ON v.code = s.code"
        )
        got = rows(
            conn,
            "SELECT source_system, health, consecutive_failures FROM landing.v_feed_health "
            "WHERE source_system IN ('s_never', 's_after') ORDER BY 1",
        )
        conn.rollback()
    assert got == [("s_after", "failing", 2), ("s_never", "never_loaded", 1)]


# ---- a database whose default isolation is not READ COMMITTED --------------------------------------


def _pending_writer_cutover(conn: psycopg.Connection[Any]) -> None:
    conn.execute(
        "INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, "
        "cutover_at, decided_by) SELECT o.source_system_id, n.source_system_id, 'health_finding', c.customer_id, "
        "'2026-05-01', 'pending' FROM core.source_system o, core.source_system n, core.customer c "
        "WHERE o.code = 's_old' AND n.code = 's_new' AND c.display_name = 'Other Co'"
    )


def _pending_writer_queue(conn: psycopg.Connection[Any]) -> None:
    conn.execute(
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES ('ticket_day', '2026-01-04', 'pending writer')"
    )


@pytest.mark.parametrize("isolation", ["repeatable read", "serializable"])
@pytest.mark.parametrize("writer", [_pending_writer_cutover, _pending_writer_queue])
def test_a_database_default_isolation_does_not_hide_the_rows_of_the_writers_the_file_waited_for(
    isolation: str,
    writer: Any,
    monkeypatch: pytest.MonkeyPatch,
    clean_head_url: str,
) -> None:
    """The file waits for a READ COMMITTED writer that began after the unique index was built, and that commits
    while it waits. At REPEATABLE READ or SERIALIZABLE (the database default) the file would otherwise take its
    snapshot before the wait and miss that row: a cut-over row without its windows, a revision-7 queue row that
    is not converted (VALIDATE fails and every re-run is refused). The file starts READ COMMITTED itself."""
    original = alembic.util.load_python_file
    pending: list[psycopg.Connection[Any]] = []
    errors: list[BaseException] = []

    with seeded_0007() as url:
        with connect(url) as admin:
            admin.autocommit = True
            admin.execute(
                f'ALTER DATABASE "{one(admin, "SELECT current_database()")}" '  # type: ignore[arg-type]
                f"SET default_transaction_isolation = '{isolation}'"
            )

        def load(dir_: str, filename: str) -> Any:
            module = original(dir_, filename)
            if filename.startswith("0008_"):
                real_build = module._build_index

                def build(spec: Any) -> None:
                    real_build(spec)
                    if spec is module.UNIQUE_INDEX:
                        # right after the unique index: a writer that holds its locks until we say so
                        writer_conn = connect(url)
                        writer_conn.isolation_level = psycopg.IsolationLevel.READ_COMMITTED
                        begin(writer_conn)
                        writer(writer_conn)
                        pending.append(writer_conn)

                module._build_index = build
            return module

        monkeypatch.setattr(alembic.util, "load_python_file", load)

        def run() -> None:
            try:
                upgrade(url)
            except BaseException as exc:
                errors.append(exc)

        thread = threading.Thread(target=run)
        thread.start()
        try:
            with connect(url) as probe:
                probe.autocommit = True
                end = time.monotonic() + 60
                while time.monotonic() < end and not (
                    pending
                    and one(
                        probe,
                        "SELECT count(*) FROM pg_locks l WHERE NOT l.granted "
                        "AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())",
                    )
                ):
                    time.sleep(0.05)
                assert pending, "the writer was never started"
                # the file waits for the writer's locks (5 s per lock); it commits now
                pending[0].commit()
        finally:
            thread.join(120)
            for conn in pending:
                conn.close()
        monkeypatch.undo()
        assert errors == []
        assert revision_of(url) == "0008"
        with connect(url) as conn:
            assert rows(conn, "SELECT * FROM core.v_cutover_window_drift") == []
            assert (
                rows(
                    conn,
                    "SELECT conrelid::regclass::text, conname FROM pg_constraint WHERE NOT convalidated",
                )
                == []
            )
            if writer is _pending_writer_queue:
                assert rows(
                    conn,
                    "SELECT scope FROM summary.rebuild_queue WHERE reason = 'pending writer'",
                ) == [("ticket_all_day",)]
        command.stamp(alembic_config(url), "0007")
        upgrade(url)  # a re-run is not refused
        assert revision_of(url) == "0008"
        with connect(url) as conn:
            assert rows(conn, "SELECT * FROM core.v_cutover_window_drift") == []
        _equals_a_clean_head(url, clean_head_url)


# ---- objects of the operator that depend on what the file drops ---------------------------------------------------


def _dependents_unfiltered() -> str:
    """The wrapper's query without the exclusion of the file's own dependents."""
    return str(_wrapper().DEPENDENTS_SQL).split(" WHERE dependent <> ALL")[0]


def test_the_files_own_dependents_are_exactly_the_expected_list_at_0007_and_at_head(
    clean_head_url: str,
) -> None:
    """The exclusion list names the file's own views and nothing else: at 0007 the dependents of the dropped objects
    are exactly that list (so the list cannot hide an object of the operator's), at head they are a subset of it."""
    expected = set(_wrapper().FILE_DEPENDENTS)
    with seeded_0007() as url, connect(url) as conn:
        conn.execute("SET search_path = pg_catalog, pg_temp")
        assert {r[0] for r in rows(conn, _dependents_unfiltered())} == expected
        assert rows(conn, _wrapper().DEPENDENTS_SQL) == []
    with connect(clean_head_url) as conn:
        conn.execute("SET search_path = pg_catalog, pg_temp")
        assert {r[0] for r in rows(conn, _dependents_unfiltered())} <= expected
        assert rows(conn, _wrapper().DEPENDENTS_SQL) == []


# (statements that create the operator's object, the name the message must show, statements that drop it)
_OPERATOR_OBJECTS = {
    "view": (
        "CREATE VIEW public.op_obj AS SELECT deal_id FROM core.v_deal_offering",
        "view public.op_obj",
        "DROP VIEW public.op_obj",
    ),
    "materialized view": (
        "CREATE MATERIALIZED VIEW public.op_obj AS SELECT deal_id FROM core.v_deal_review",
        "materialized view public.op_obj",
        "DROP MATERIALIZED VIEW public.op_obj",
    ),
    "function with a BEGIN ATOMIC body": (
        "CREATE FUNCTION public.op_obj() RETURNS bigint LANGUAGE sql "
        "BEGIN ATOMIC SELECT count(*) FROM summary.v_rebuild_pending; END",
        "function public.op_obj()",
        "DROP FUNCTION public.op_obj()",
    ),
    "function returning the row type of a dropped view": (
        "CREATE FUNCTION public.op_obj() RETURNS SETOF core.v_deal_review LANGUAGE sql "
        "AS 'SELECT * FROM core.v_deal_review'",
        "function public.op_obj()",
        "DROP FUNCTION public.op_obj()",
    ),
    "view in a hub schema": (
        "CREATE VIEW summary.op_obj AS SELECT scope FROM summary.v_rebuild_pending",
        "view summary.op_obj",
        "DROP VIEW summary.op_obj",
    ),
    "view that calls a dropped function": (
        "CREATE VIEW public.op_obj AS SELECT core.ticket_chain_head(1) AS head",
        "view public.op_obj",
        "DROP VIEW public.op_obj",
    ),
    "rule of another kind on a table": (
        "CREATE TABLE public.op_tbl (id bigint); "
        "CREATE RULE op_rule AS ON INSERT TO public.op_tbl DO ALSO "
        "INSERT INTO public.op_tbl SELECT deal_id FROM core.v_deal_review",
        "rule op_rule on table public.op_tbl",
        "DROP TABLE public.op_tbl",
    ),
    "check constraint": (
        "CREATE TABLE public.op_tbl (c numeric); "
        "ALTER TABLE public.op_tbl ADD CONSTRAINT op_chk CHECK (core.deal_quantity('x', 1, 1, 1) > 0)",
        "constraint op_chk on table public.op_tbl",
        "DROP TABLE public.op_tbl",
    ),
    "column default": (
        "CREATE TABLE public.op_tbl (c numeric DEFAULT core.deal_quantity('x', 1, 1, 1))",
        "default value for column c of table public.op_tbl",
        "DROP TABLE public.op_tbl",
    ),
    "index expression": (
        "CREATE TABLE public.op_tbl (c numeric); "
        "CREATE INDEX op_idx ON public.op_tbl ((core.deal_quantity('x', c, 1, 1)))",
        "index public.op_idx",
        "DROP TABLE public.op_tbl",
    ),
    "column of the array type of a dropped view": (
        "CREATE TABLE public.op_tbl (c core.v_deal_review[])",
        "column c of table public.op_tbl",
        "DROP TABLE public.op_tbl",
    ),
    "view with a column of that row type (named once, not once more for the column)": (
        "CREATE VIEW public.op_obj AS SELECT ARRAY[]::core.v_deal_review[] AS c",
        "view public.op_obj",
        "DROP VIEW public.op_obj",
    ),
    "view over a view": (
        "CREATE VIEW public.op_base AS SELECT source_cutover_id FROM core.v_cutover_identity; "
        "CREATE VIEW public.op_obj AS SELECT source_cutover_id FROM public.op_base",
        "view public.op_base",
        "DROP VIEW public.op_obj; DROP VIEW public.op_base",
    ),
    # A rule on a view the file drops dies with that view, unless it names ANOTHER object the file drops, one that the
    # file drops first (README "Pre-flight"): then the DROP stops with 2BP01 on every attempt. The fix is the README's:
    # DROP RULE <name> ON <view>.
    "rule on v_deal_offering that reads v_deal_review": (
        "CREATE TABLE public.op_tbl (id bigint); "
        "CREATE RULE op_rule AS ON INSERT TO core.v_deal_offering DO ALSO "
        "INSERT INTO public.op_tbl SELECT deal_id FROM core.v_deal_review",
        "rule op_rule on view core.v_deal_offering",
        "DROP RULE op_rule ON core.v_deal_offering; DROP TABLE public.op_tbl",
    ),
    "rule on v_cutover_identity that reads v_deal_review": (
        "CREATE TABLE public.op_tbl (id bigint); "
        "CREATE RULE op_rule AS ON INSERT TO core.v_cutover_identity DO ALSO "
        "INSERT INTO public.op_tbl SELECT deal_id FROM core.v_deal_review",
        "rule op_rule on view core.v_cutover_identity",
        "DROP RULE op_rule ON core.v_cutover_identity; DROP TABLE public.op_tbl",
    ),
    "rule on v_cutover_identity that reads v_rebuild_pending": (
        "CREATE TABLE public.op_tbl (id bigint); "
        "CREATE RULE op_rule AS ON INSERT TO core.v_cutover_identity DO ALSO "
        "INSERT INTO public.op_tbl SELECT count(*) FROM summary.v_rebuild_pending",
        "rule op_rule on view core.v_cutover_identity",
        "DROP RULE op_rule ON core.v_cutover_identity; DROP TABLE public.op_tbl",
    ),
    "rule on v_cutover_identity that calls the four-argument deal_quantity": (
        "CREATE TABLE public.op_tbl (id bigint); "
        "CREATE RULE op_rule AS ON INSERT TO core.v_cutover_identity DO ALSO "
        "INSERT INTO public.op_tbl SELECT core.deal_quantity('x', 1, 1, 1)::bigint",
        "rule op_rule on view core.v_cutover_identity",
        "DROP RULE op_rule ON core.v_cutover_identity; DROP TABLE public.op_tbl",
    ),
    "rule on v_rebuild_pending that reads v_deal_review": (
        "CREATE TABLE public.op_tbl (id bigint); "
        "CREATE RULE op_rule AS ON INSERT TO summary.v_rebuild_pending DO ALSO "
        "INSERT INTO public.op_tbl SELECT deal_id FROM core.v_deal_review",
        "rule op_rule on view summary.v_rebuild_pending",
        "DROP RULE op_rule ON summary.v_rebuild_pending; DROP TABLE public.op_tbl",
    ),
    "rule on v_rebuild_pending that reads itself and v_deal_review": (
        "CREATE TABLE public.op_tbl (id bigint); "
        "CREATE RULE op_rule AS ON INSERT TO summary.v_rebuild_pending DO ALSO "
        "INSERT INTO public.op_tbl SELECT count(*) FROM summary.v_rebuild_pending "
        "UNION ALL SELECT deal_id FROM core.v_deal_review",
        "rule op_rule on view summary.v_rebuild_pending",
        "DROP RULE op_rule ON summary.v_rebuild_pending; DROP TABLE public.op_tbl",
    ),
}


@pytest.mark.parametrize("kind", list(_OPERATOR_OBJECTS))
def test_an_object_that_depends_on_what_the_file_drops_stops_the_preflight_and_names_it(
    kind: str,
) -> None:
    create, label, drop = _OPERATOR_OBJECTS[kind]
    with seeded_0007() as url:
        with connect(url) as conn:
            conn.execute(create)  # type: ignore[arg-type]
            conn.commit()
        with pytest.raises(CommandError) as caught:
            upgrade(url)
        message = str(caught.value)
        assert message.startswith("0008 pre-flight: 1 object(s) depend on objects 0008 drops: ")
        assert f"drops: {label}; see README" in message
        assert revision_of(url) == "0007"
        assert _no_0008_object(url)  # nothing, not even the unique index, was built
        with connect(url) as conn:
            conn.execute(drop)  # type: ignore[arg-type]
            conn.commit()
        upgrade(url)
        assert revision_of(url) == "0008"


def test_a_rule_on_a_dropped_view_dies_with_it_and_blocks_nothing() -> None:
    """A rule of the operator's ON a view the file drops (here one that names that view in its own action) is dropped
    with it: it is no dependent. The wrapper's query used to name it as a view."""
    with seeded_0007() as url:
        with connect(url) as conn:
            conn.execute("CREATE TABLE public.op_tbl (scope text)")
            conn.execute(
                "CREATE RULE op_rule AS ON INSERT TO summary.v_rebuild_pending DO INSTEAD "
                "INSERT INTO public.op_tbl SELECT scope FROM summary.v_rebuild_pending"
            )
            # a rule that names only the ROW TYPE of its own view, and one on another dropped view
            conn.execute(
                "CREATE RULE op_type_rule AS ON INSERT TO core.v_deal_review DO ALSO "
                "INSERT INTO public.op_tbl SELECT (NULL::core.v_deal_review)::text"
            )
            conn.execute(
                "CREATE RULE op_self_rule AS ON INSERT TO core.v_cutover_identity DO ALSO "
                "INSERT INTO public.op_tbl SELECT source_cutover_id::text FROM core.v_cutover_identity"
            )
            conn.commit()
            conn.execute("SET search_path = pg_catalog, pg_temp")
            # the type rule does depend on the row type (so that the query's type branch is what skips it)
            assert rows(
                conn,
                "SELECT d.refclassid::regclass::text FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid "
                "AND d.classid = 'pg_rewrite'::regclass WHERE r.rulename = 'op_type_rule' AND d.deptype = 'n' "
                "AND d.refclassid = 'pg_type'::regclass",
            ) == [("pg_type",)]
            assert rows(conn, _wrapper().DEPENDENTS_SQL) == []
            conn.rollback()
        upgrade(url)
        assert revision_of(url) == "0008"


def test_a_rule_of_another_kind_is_named_by_what_it_is_and_the_files_own_view_rule_is_not_named() -> (
    None
):
    """Only a view's `_RETURN` rule is labelled `view x` (and left out when x is one of the file's own views): an
    operator's rule on a table or on one of the file's own views is named as a rule."""
    with seeded_0007() as url, connect(url) as conn:
        conn.execute("CREATE TABLE public.op_tbl (id bigint)")
        conn.execute(
            "CREATE RULE op_on_table AS ON INSERT TO public.op_tbl DO ALSO "
            "INSERT INTO public.op_tbl SELECT deal_id FROM core.v_deal_review"
        )
        conn.execute(
            "CREATE RULE op_on_file_view AS ON DELETE TO core.v_ticket_live DO INSTEAD "
            "INSERT INTO public.op_tbl SELECT deal_id FROM core.v_deal_review"
        )
        conn.commit()
        conn.execute("SET search_path = pg_catalog, pg_temp")
        got = [r[0] for r in rows(conn, _wrapper().DEPENDENTS_SQL)]
        conn.rollback()
    assert got == [
        "rule op_on_file_view on view core.v_ticket_live",
        "rule op_on_table on table public.op_tbl",
    ]


_SEVEN_INDEXES = (
    "core.identity_link_open_proposal_uq",
    "core.source_identity_sfkey_idx",
    "summary.rebuild_queue_scope_day_idx",
    "summary.rebuild_queue_done_idx",
    "summary.rebuild_queue_identity_idx",
    "summary.rebuild_queue_customer_idx",
    "landing.load_batch_success_idx",
)


def test_a_database_default_of_quote_all_identifiers_changes_nothing_in_the_upgrade(
    clean_head_url: str,
) -> None:
    """With the default on, the catalog functions quote every name: the pre-flight must still find nothing on a clean
    0007 (it compares the names of the file's own views), the final check must still accept the indexes, and a re-run
    must not take the quoted definition of an index for another one (it would drop and build it again)."""
    with seeded_0007() as url:
        name = make_url(url).database
        with connect(url) as conn:
            conn.execute(f'ALTER DATABASE "{name}" SET quote_all_identifiers = on')  # type: ignore[arg-type]
            conn.commit()
        upgrade(url)
        assert revision_of(url) == "0008"
        oids = _index_oids(url)
        assert sorted(oids) == sorted(_SEVEN_INDEXES)
        command.stamp(alembic_config(url), "0007")
        upgrade(url)  # the pre-flight and the index steps run again
        assert revision_of(url) == "0008"
        assert _index_oids(url) == oids  # nothing was dropped and built again
        with connect(url) as conn:
            conn.execute(f'ALTER DATABASE "{name}" RESET quote_all_identifiers')  # type: ignore[arg-type]
            conn.commit()
        _equals_a_clean_head(url, clean_head_url)


def _index_oids(url: str) -> dict[str, int]:
    names = ", ".join(f"'{i}'" for i in _SEVEN_INDEXES)
    with connect(url) as conn:
        return {
            r[0]: r[1]
            for r in rows(
                conn,
                "SELECT n.nspname || '.' || c.relname, c.oid::int FROM pg_class c "  # noqa: S608
                f"JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname || '.' || c.relname IN ({names})",
            )
        }


def test_the_readme_query_for_the_seven_indexes_returns_seven_valid_rows(
    clean_head_url: str,
) -> None:
    query = next(
        line.strip().strip("`")
        for line in README.read_text(encoding="utf-8").splitlines()
        if "'core.identity_link_open_proposal_uq'" in line and line.strip().startswith("`SELECT")
    )
    with connect(clean_head_url) as conn:
        got = rows(conn, query)
    unique = "core.identity_link_open_proposal_uq"
    assert got == [(name, True, name == unique) for name in sorted(_SEVEN_INDEXES)]
    assert {*_SEVEN_INDEXES} == {
        f"{s.schema}.{s.name}" for s in (_wrapper().UNIQUE_INDEX, *_wrapper()._INDEXES)
    }


def test_the_preflight_caps_the_names_at_ten() -> None:
    with seeded_0007() as url:
        with connect(url) as conn:
            for i in range(12):
                conn.execute(  # type: ignore[call-overload]
                    f"CREATE VIEW public.op_{i:02d} AS SELECT deal_id FROM core.v_deal_offering"  # noqa: S608
                )
            conn.commit()
        with pytest.raises(CommandError) as caught:
            upgrade(url)
        names = ", ".join(f"view public.op_{i:02d}" for i in range(10))
        assert f"12 object(s) depend on objects 0008 drops: {names} and 2 more;" in str(
            caught.value
        )


def test_views_on_objects_the_file_only_replaces_do_not_block_and_a_rerun_reports_nothing(
    clean_head_url: str,
) -> None:
    """A view over core.v_ticket_live (replaced, not dropped) is no dependent in the sense of the pre-flight. A re-run
    of a finished upgrade (the dropped objects are gone, three views were created again) finds nothing either."""
    with seeded_0007() as url:
        with connect(url) as conn:
            conn.execute("CREATE VIEW public.op_live AS SELECT ticket_id FROM core.v_ticket_live")
            conn.commit()
        upgrade(url)
        assert revision_of(url) == "0008"
        with connect(url) as conn:
            assert one(conn, "SELECT to_regclass('public.op_live') IS NOT NULL") is True
            conn.execute("DROP VIEW public.op_live")
            conn.commit()
        command.stamp(alembic_config(url), "0007")
        upgrade(url)  # the pre-flight runs again at head: nothing to report
        assert revision_of(url) == "0008"
        _equals_a_clean_head(url, clean_head_url)


def test_the_preflight_of_a_rerun_at_head_names_an_object_over_a_recreated_view() -> None:
    """At head the file drops core.v_deal_offering and creates it again on a re-run: an object over it blocks too."""
    with seeded_0007() as url:
        upgrade(url)
        with connect(url) as conn:
            conn.execute("CREATE VIEW public.op_obj AS SELECT deal_id FROM core.v_deal_offering")
            conn.commit()
        command.stamp(alembic_config(url), "0007")
        with pytest.raises(CommandError, match=r"drops: view public\.op_obj; see README"):
            upgrade(url)


README_SAVE_RULE = "SELECT definition FROM pg_rules WHERE schemaname = '<schema>' AND tablename = '<view>' AND rulename = '<rule>';"
README_DROP_RULE = "DROP RULE <rule> ON <schema>.<view>;"


def test_the_readme_saves_and_drops_a_rule_on_a_dropped_view_that_the_preflight_reports() -> None:
    text_ = README.read_text(encoding="utf-8")
    assert README_SAVE_RULE in text_
    assert README_DROP_RULE in text_

    def fill(statement: str) -> str:
        return (
            statement.replace("<schema>", "core")
            .replace("<view>", "v_deal_offering")
            .replace("<rule>", "op_rule")
        )

    with seeded_0007() as url:
        with connect(url) as conn:
            conn.execute("CREATE TABLE public.op_tbl (id bigint)")
            conn.execute(
                "CREATE RULE op_rule AS ON INSERT TO core.v_deal_offering DO ALSO "
                "INSERT INTO public.op_tbl SELECT deal_id FROM core.v_deal_review"
            )
            conn.commit()
        with pytest.raises(
            CommandError, match=r"drops: rule op_rule on view core\.v_deal_offering;"
        ):
            upgrade(url)
        with connect(url) as conn:
            saved = rows(conn, fill(README_SAVE_RULE))
            assert len(saved) == 1
            assert str(saved[0][0]).startswith("CREATE RULE op_rule AS")
            conn.execute(fill(README_DROP_RULE))  # type: ignore[arg-type]
            conn.commit()
        upgrade(url)
        assert revision_of(url) == "0008"


def _readme_index_statements() -> list[str]:
    return [
        line.strip()
        for line in README.read_text(encoding="utf-8").splitlines()
        if line.strip().startswith(
            ("CREATE UNIQUE INDEX CONCURRENTLY ", "CREATE INDEX CONCURRENTLY ")
        )
    ]


def _readme_index_query() -> str:
    return next(
        line.strip().strip("`")
        for line in README.read_text(encoding="utf-8").splitlines()
        if "'core.identity_link_open_proposal_uq'" in line and line.strip().startswith("`SELECT")
    )


def _index_facts(conn: psycopg.Connection[Any]) -> dict[str, tuple[str, bool, bool]]:
    conn.execute("SET search_path = pg_catalog, pg_temp")
    out = {
        r[0]: (r[1], r[2], r[3])
        for r in rows(
            conn,
            "SELECT n.nspname || '.' || c.relname, pg_get_indexdef(i.indexrelid), i.indisvalid, i.indisunique "  # noqa: S608
            "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname || '.' || c.relname IN ({', '.join(repr(i) for i in _SEVEN_INDEXES)})",
        )
    }
    conn.execute("RESET search_path")
    return out


def test_the_readme_statements_rebuild_the_seven_indexes_as_the_migration_built_them() -> None:
    """The recovery recipe of "Failure states": drop each index, run its README statement. The result is the migration's
    own index (same definition, valid, unique only for the unique one). A non-unique rebuild is shown by the check query
    and really breaks core.merge_customer, and a re-run at 0008 does not repair it."""
    statements = _readme_index_statements()
    assert len(statements) == 7
    with seeded_0007() as url:
        upgrade(url)
        with connect(url) as conn:
            want = _index_facts(conn)
            conn.rollback()
        assert sorted(want) == sorted(_SEVEN_INDEXES)
        with psycopg.connect(libpq_url(url), autocommit=True) as conn:
            for name in _SEVEN_INDEXES:
                conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")  # type: ignore[arg-type]
            for statement in statements:
                conn.execute(statement)  # type: ignore[arg-type]
            assert _index_facts(conn) == want
            # the check query: seven rows, valid, unique only for core.identity_link_open_proposal_uq
            assert rows(conn, _readme_index_query()) == [
                (name, True, name == "core.identity_link_open_proposal_uq")
                for name in sorted(_SEVEN_INDEXES)
            ]
            # the old recipe built the unique index as a plain one: the query now shows it (a row that is not as listed)
            conn.execute("DROP INDEX CONCURRENTLY core.identity_link_open_proposal_uq")
            conn.execute(
                "CREATE INDEX CONCURRENTLY identity_link_open_proposal_uq ON core.identity_link "
                "(source_identity_id, customer_id) WHERE link_status = 'proposed' AND valid_to IS NULL"
            )
            assert (
                "core.identity_link_open_proposal_uq",
                True,
                False,
            ) in rows(conn, _readme_index_query())
        with connect(url) as conn:
            begin(conn)
            conn.execute(
                "INSERT INTO core.customer (display_name) VALUES ('Merge from'), ('Merge into')"
            )
            conn.execute(
                "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, "
                "link_status) SELECT i.source_identity_id, c.customer_id, 'name_suggested', 0.4, 'proposed' "
                "FROM core.source_identity i JOIN core.source_system s USING (source_system_id), core.customer c "
                "WHERE s.code = 's_crm' AND i.source_key = 'A1' AND c.display_name IN ('Merge from', 'Merge into')"
            )
            with pytest.raises(psycopg.Error, match="no unique or exclusion constraint matching"):
                conn.execute(
                    "SELECT core.merge_customer((SELECT customer_id FROM core.customer WHERE display_name = 'Merge from'), "
                    "(SELECT customer_id FROM core.customer WHERE display_name = 'Merge into'), 'test')"
                )
            conn.rollback()
        upgrade(url)  # stamped 0008 already: nothing runs, nothing repairs it
        with connect(url) as conn:
            assert _index_facts(conn)["core.identity_link_open_proposal_uq"][2] is False
            conn.rollback()
        with psycopg.connect(libpq_url(url), autocommit=True) as conn:
            conn.execute("DROP INDEX CONCURRENTLY core.identity_link_open_proposal_uq")
            conn.execute(statements[0])  # type: ignore[arg-type]
            assert _index_facts(conn) == want


# ---- a version table that is not 0007 or 0008 in the middle of a run -----------------------------------------------

README_RESTORE_VERSION = "uv run alembic stamp --purge 0007"


def _break_version(url: str, how: str) -> None:
    with connect(url) as conn:
        if how == "empty":
            conn.execute("DELETE FROM alembic_version")
        elif how == "two rows":
            conn.execute("INSERT INTO alembic_version (version_num) VALUES ('0008')")
        else:
            conn.execute("UPDATE alembic_version SET version_num = '0005'")
        conn.commit()


def _tamper_with_the_version(
    monkeypatch: pytest.MonkeyPatch, step: str, url: str, how: str
) -> None:
    """Change the version table in the middle of the run: after the unique index of half state A, or right before the final
    check of half state B (the file has committed then)."""
    original = alembic.util.load_python_file

    def load(dir_: str, filename: str) -> Any:
        module = original(dir_, filename)
        if filename.startswith("0008_"):
            if step == "A":
                real_build = module._build_index

                def build(spec: Any) -> None:
                    real_build(spec)
                    if spec is module.UNIQUE_INDEX:
                        _break_version(url, how)

                module._build_index = build
            else:
                real_verify = module._verify

                def verify() -> None:
                    _break_version(url, how)
                    real_verify()

                module._verify = verify
        return module

    monkeypatch.setattr(alembic.util, "load_python_file", load)


def _cli(url: str, command_line: str) -> subprocess.CompletedProcess[str]:
    """A command of the README, as printed (``uv run ...``), against ``url``."""
    env = {**os.environ, "CEM_DATABASE_URL": url, "CEM_ENVIRONMENT": "dev"}
    return subprocess.run(  # noqa: S603
        command_line.split(),
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=240,
        check=False,
    )


@pytest.mark.parametrize("step", ["A", "B"])
@pytest.mark.parametrize(
    ("how", "found"),
    [
        ("empty", "found: no version row"),
        ("two rows", "found: 0007, 0008"),
        ("wrong version", "found: 0005"),
    ],
)
def test_a_version_table_changed_during_the_run_is_restored_as_the_readme_says(
    monkeypatch: pytest.MonkeyPatch, clean_head_url: str, step: str, how: str, found: str
) -> None:
    """The run started because Alembic read 0007, so the schema is at least 0007 whatever the table holds afterwards:
    "alembic stamp 0001" (the psql-baseline recipe) is wrong here. The README's own commands repair it."""
    text_ = README.read_text(encoding="utf-8")
    row = next(
        line
        for line in text_.splitlines()
        if line.startswith(
            "| `error: migration_error: 0008: the version is no longer 0007 (found: 0005)"
        )
    )
    assert README_RESTORE_VERSION in row
    assert "Do not stamp `0001`" in row
    assert "A hub whose baseline was loaded with psql" not in row
    with seeded_0007() as url:
        _tamper_with_the_version(monkeypatch, step, url, how)
        tail = "nothing was changed by this run" if step == "A" else "this run stamps nothing"
        with pytest.raises(CommandError) as caught:
            upgrade(url)
        assert str(caught.value) == f"0008: the version is no longer 0007 ({found}); {tail}"
        monkeypatch.undo()
        with connect(url) as conn:
            file_committed = one(
                conn, "SELECT to_regclass('core.cutover_identity_window') IS NOT NULL"
            )
        assert file_committed is (step == "B")
        # the psql-baseline recipe fails on a schema that is at 0007 or later
        wrong = _cli(url, "uv run alembic stamp --purge 0001")
        assert wrong.returncode == 0, wrong.stderr
        failed = _cli(url, "uv run cem db upgrade")
        assert failed.returncode != 0
        assert "DuplicateTable" in failed.stderr, failed.stderr
        assert revision_of(url) == "0001"
        # what the README says: restore the single row, run again
        restored = _cli(url, README_RESTORE_VERSION)
        assert restored.returncode == 0, restored.stderr
        assert revision_of(url) == "0007"
        rerun = _cli(url, "uv run cem db upgrade")
        assert rerun.returncode == 0, rerun.stderr
        assert revision_of(url) == "0010"  # the README's bare re-run goes on past 0008
        _equals_a_clean_head(url, clean_head_url)
