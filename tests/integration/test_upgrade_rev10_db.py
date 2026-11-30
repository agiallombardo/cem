"""Migration 0007 on a database that already holds data: conversions, the pre-flight and a failed or re-run upgrade."""

from __future__ import annotations

import threading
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

from tests.integration.conftest import alembic_config, throwaway_database
from tests.integration.rev10_catalog import compare, libpq_url, snapshot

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
README_LOOP_REPAIR = (
    "UPDATE core.customer SET source_parent_customer_id = NULL WHERE customer_id = <customer_id>;"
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


def upgrade(url: str, revision: str = "head") -> None:
    command.upgrade(alembic_config(url), revision)


def revision_of(url: str) -> str:
    with connect(url) as conn:
        return str(one(conn, "SELECT version_num FROM alembic_version"))


def seed_0006(url: str) -> None:
    upgrade(url, "0006")
    with connect(url) as conn:
        conn.execute(SEED.read_text(encoding="utf-8"))  # type: ignore[arg-type]


@contextmanager
def seeded_0006() -> Iterator[str]:
    with throwaway_database() as url:
        seed_0006(url)
        yield url


def facts(url: str) -> dict[str, Any]:
    """What the upgrade is compared against: taken at 0006, taken again at head."""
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
    with seeded_0006() as url:
        before = facts(url)
        upgrade(url)
        yield Upgraded(url, before, facts(url))


# ---- B: an upgrade with data -------------------------------------------------------------------


def test_revision_7_queue_rows_are_converted_and_a_rebuild_is_queued(upgraded: Upgraded) -> None:
    with connect(upgraded.url) as conn:
        got = rows(
            conn,
            "SELECT reason, scope, source_identity_id IS NULL, from_day::text, processed_at IS NULL "
            "FROM summary.rebuild_queue WHERE reason LIKE 'seed%' OR reason = 'migration 0007' "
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
        ("migration 0007", "ticket_all_day", True, "2026-01-03", True),
        ("migration 0007", "alert_all_day", True, "2026-02-01", True),
        ("migration 0007", "all_sold", True, "2026-02-10", True),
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


def _break_0006_rows(url: str) -> None:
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


def _repair_0006_rows(url: str) -> None:
    with connect(url) as conn:
        begin(conn)
        conn.execute(
            "UPDATE core.ticket SET source_url = 'https://old.example/T-100' WHERE source_key = 'T-100'"
        )
        conn.execute("UPDATE core.alert SET source_url = 'https://old.example/AL-1'")
        assert readme_repair_duplicate_proposals(conn) == 2
        conn.execute("DELETE FROM summary.rebuild_queue WHERE reason = 'bad all_sold'")
        conn.commit()


def _no_0007_object(url: str) -> bool:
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
    with seeded_0006() as url:
        _break_0006_rows(url)
        with pytest.raises(CommandError) as caught:
            upgrade(url)
        message = str(caught.value)
        assert message.startswith("0007 pre-flight: ")
        assert "core.ticket.source_url: 1 row(s)" in message
        assert "core.alert.source_url: 1 row(s)" in message
        assert "summary.rebuild_queue: 1 row(s)" in message
        assert "core.identity_link: 2 group(s) of duplicate open proposals" in message
        assert "README 'Deploying migrations'" in message
        assert "SECRETCANARY" not in message
        assert revision_of(url) == "0006"
        assert _no_0007_object(url)
        _repair_0006_rows(url)
        upgrade(url)
        assert revision_of(url) == "0007"


# ---- D: a failure after the file committed, and re-runs ------------------------------------------


@pytest.fixture
def no_preflight(monkeypatch: pytest.MonkeyPatch) -> None:
    """Alembic loads the version file itself, so patch the loader: the module comes back with its
    pre-flight replaced (the wrapper looks `_preflight` up when `upgrade` runs)."""
    original = alembic.util.load_python_file

    def load(dir_: str, filename: str) -> Any:
        module = original(dir_, filename)
        if filename.startswith("0007_"):
            module._preflight = lambda: None
        return module

    monkeypatch.setattr(alembic.util, "load_python_file", load)


def _equals_a_clean_head(url: str, clean_head_url: str) -> None:
    assert compare(snapshot(libpq_url(clean_head_url)), snapshot(libpq_url(url))) == []


def test_a_bad_url_fails_validation_after_the_file_committed_and_a_rerun_finishes(
    clean_head_url: str, no_preflight: None
) -> None:
    with seeded_0006() as url:
        with connect(url) as conn:
            begin(conn)
            conn.execute(
                "UPDATE core.ticket SET source_url = 'ftp://host/x' WHERE source_key = 'T-100'"
            )
            conn.commit()
        with pytest.raises(Exception, match="ticket_source_url_check"):
            upgrade(url)
        assert revision_of(url) == "0006"  # alembic stays; the file's objects are there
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
        assert revision_of(url) == "0007"
        _equals_a_clean_head(url, clean_head_url)


def test_a_duplicate_proposal_fails_the_index_build_and_leaves_no_invalid_index(
    clean_head_url: str, no_preflight: None
) -> None:
    with seeded_0006() as url:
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
        assert revision_of(url) == "0006"
        assert _no_0007_object(url)
        with connect(url) as conn:
            assert (
                rows(conn, "SELECT indexrelid::regclass::text FROM pg_index WHERE NOT indisvalid")
                == []
            )
            begin(conn)
            assert readme_repair_duplicate_proposals(conn) == 1
            conn.commit()
        upgrade(url)
        assert revision_of(url) == "0007"
        _equals_a_clean_head(url, clean_head_url)


def test_a_lock_held_by_another_session_stops_the_file_before_it_changes_anything(
    clean_head_url: str,
) -> None:
    with seeded_0006() as url:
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
        assert revision_of(url) == "0006"
        with connect(url) as conn:
            assert one(conn, "SELECT to_regclass('core.cutover_identity_window') IS NULL") is True
            assert one(
                conn,
                "SELECT NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'summary.rebuild_queue'::regclass "
                "AND attname = 'queued_xid' AND NOT attisdropped)",
            )
        upgrade(url)
        assert revision_of(url) == "0007"
        _equals_a_clean_head(url, clean_head_url)


def test_a_failure_inside_the_file_rolls_the_whole_file_back(clean_head_url: str) -> None:
    """The file runs in the migration's one transaction: a dependent view that blocks DROP VIEW (no
    CASCADE) stops it halfway, and the column added at its start is gone again."""
    with seeded_0006() as url:
        with connect(url) as conn:
            conn.execute("CREATE VIEW public.blocker AS SELECT * FROM core.v_deal_offering")
            conn.commit()
        with pytest.raises(psycopg.errors.DependentObjectsStillExist):
            upgrade(url)
        assert revision_of(url) == "0006"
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

    with seeded_0006() as url:

        def load(dir_: str, filename: str) -> Any:
            module = original(dir_, filename)
            if filename.startswith("0007_"):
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
        assert revision_of(url) == "0006"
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


README_LOOP_QUERY = (
    "WITH RECURSIVE walk(start_id, customer_id) AS ("
    "SELECT customer_id, COALESCE(merged_into_customer_id, parent_customer_id) FROM core.customer "
    "WHERE COALESCE(merged_into_customer_id, parent_customer_id) IS NOT NULL "
    "UNION ALL "
    "SELECT w.start_id, COALESCE(c.merged_into_customer_id, c.parent_customer_id) "
    "FROM walk w JOIN core.customer c ON c.customer_id = w.customer_id "
    "WHERE COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL"
    ") CYCLE customer_id SET is_cycle USING path "
    "SELECT DISTINCT start_id AS customer_id FROM walk WHERE customer_id = start_id ORDER BY 1;"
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
    with seeded_0006() as url:
        upgrade(url)
        with connect(url) as conn:
            before = rows(conn, "SELECT r::text FROM summary.rebuild_queue r ORDER BY rebuild_id")
        command.stamp(alembic_config(url), "0006")
        assert revision_of(url) == "0006"
        upgrade(url)  # the file and the index steps run again
        assert revision_of(url) == "0007"
        with connect(url) as conn:
            after = rows(conn, "SELECT r::text FROM summary.rebuild_queue r ORDER BY rebuild_id")
            per_scope = rows(
                conn,
                "SELECT scope, count(*) FROM summary.rebuild_queue "
                "WHERE reason = 'migration 0007' AND processed_at IS NULL GROUP BY 1 ORDER BY 1",
            )
            assert rows(conn, "SELECT * FROM core.v_cutover_window_drift") == []
        assert per_scope == [("alert_all_day", 1), ("all_sold", 1), ("ticket_all_day", 1)]
        assert after == before  # nothing added, nothing converted twice, queued_xid unchanged
        _equals_a_clean_head(url, clean_head_url)


@pytest.mark.parametrize("scope", ["ticket_day", "alert_day"])
def test_the_preflight_refuses_a_customer_only_day_row_and_ignores_an_ended_duplicate_proposal(
    scope: str,
) -> None:
    with seeded_0006() as url, connect(url) as conn:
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
        assert revision_of(url) == "0006"
        begin(conn)
        conn.execute("DELETE FROM summary.rebuild_queue WHERE reason = 'customer only'")
        conn.commit()
        upgrade(url)
        assert revision_of(url) == "0007"


def test_a_customer_loop_stops_the_preflight_and_a_corrected_parent_lets_it_pass() -> None:
    with seeded_0006() as url, connect(url) as conn:
        begin(conn)
        conn.execute("ALTER TABLE core.customer DISABLE TRIGGER USER")  # the trigger refuses loops
        conn.execute(
            "UPDATE core.customer SET parent_customer_id = "
            "(SELECT customer_id FROM core.customer WHERE display_name = 'Child Co') "
            "WHERE display_name = 'Parent Co'"
        )
        conn.execute("ALTER TABLE core.customer ENABLE TRIGGER USER")
        conn.commit()
        text_ = README.read_text(encoding="utf-8")
        assert README_LOOP_QUERY in text_
        assert README_LOOP_REPAIR in text_
        loop = rows(conn, README_LOOP_QUERY)  # ends: a cycle does not run forever
        assert len(loop) == 2
        with pytest.raises(CommandError) as caught:
            upgrade(url)
        assert (
            "core.customer: 2 customer(s) on a loop of merged_into_customer_id / parent_customer_id"
            in str(caught.value)
        )
        assert revision_of(url) == "0006"
        begin(conn)
        child = one(conn, "SELECT customer_id FROM core.customer WHERE display_name = 'Child Co'")
        conn.execute(README_LOOP_REPAIR.replace("<customer_id>", str(child)))  # type: ignore[arg-type]
        conn.commit()
        assert rows(conn, README_LOOP_QUERY) == []
        upgrade(url)
        assert revision_of(url) == "0007"


def test_in_the_half_state_the_old_merge_fails_when_both_customers_hold_the_same_proposal() -> None:
    """README / header: 0006 plus identity_link_open_proposal_uq (the file has not run yet)."""
    with seeded_0006() as url, connect(url) as conn:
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
        assert revision_of(url) == "0007"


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
