"""End-state assertions of a freshly migrated database (moved from the old upgrade tests, which went with the
squashed migrations): every constraint validated, every index valid, the partition horizon, the replaced objects
gone, and the rebuild-queue, URL, merge and feed-health behaviour a database at head must have.

Every test runs in a transaction that is rolled back, against a database no other test writes to."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from alembic import command

from tests.integration.conftest import alembic_config, throwaway_database
from tests.integration.rev10_catalog import libpq_url

pytestmark = pytest.mark.integration

_SESSION = (
    "SELECT set_config('TimeZone', 'UTC', true), set_config('DateStyle', 'ISO, MDY', true), "
    "set_config('cem.actor', 'test', true)"
)


@pytest.fixture
def conn(clean_head_url: str) -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(libpq_url(clean_head_url)) as c:
        c.execute(_SESSION)  # type: ignore[arg-type]
        yield c
        c.rollback()


def _one(conn: psycopg.Connection[Any], sql: str) -> Any:
    row = conn.execute(sql).fetchone()  # type: ignore[arg-type]
    assert row is not None
    return row[0]


def _rows(conn: psycopg.Connection[Any], sql: str) -> list[tuple[Any, ...]]:
    return conn.execute(sql).fetchall()  # type: ignore[arg-type]


def _seed_identity(conn: psycopg.Connection[Any]) -> None:
    conn.execute(
        "INSERT INTO core.source_system (code, name, domain) VALUES ('s_crm', 'CRM', 'crm')"  # type: ignore[arg-type]
    )
    conn.execute(
        "INSERT INTO core.source_identity (source_system_id, entity_kind, source_key, source_name) "  # type: ignore[arg-type]
        "SELECT source_system_id, 'account', 'A1', 'Acct one' FROM core.source_system WHERE code = 's_crm'"
    )


def test_every_constraint_is_validated_and_every_index_is_valid(
    conn: psycopg.Connection[Any],
) -> None:
    not_valid = _rows(
        conn,
        "SELECT conrelid::regclass::text, conname FROM pg_constraint "
        "WHERE NOT convalidated AND connamespace IN "
        "('core'::regnamespace, 'fin'::regnamespace, 'landing'::regnamespace, 'summary'::regnamespace)",
    )
    bad_indexes = _rows(
        conn,
        "SELECT indexrelid::regclass::text FROM pg_index WHERE NOT indisvalid OR NOT indisready",
    )
    assert not_valid == []
    assert bad_indexes == []


def test_the_partition_horizon_lists_range_partitioned_tables_only(
    conn: psycopg.Connection[Any],
) -> None:
    # landing.shadow_record is partitioned by LIST and has no year partitions: a view that listed every partitioned
    # table would show it (count 0, below_minimum).
    strategy = _one(
        conn,
        "SELECT partstrat FROM pg_partitioned_table WHERE partrelid = 'landing.shadow_record'::regclass",
    )
    horizon = {r[0] for r in _rows(conn, "SELECT partitioned_table FROM core.v_partition_horizon")}
    assert strategy == "l"
    assert horizon == {
        "core.alert",
        "core.alert_step",
        "core.journey_event",
        "core.measure_daily",
        "landing.source_record",
    }


def test_every_table_and_partition_has_the_utc_guard(conn: psycopg.Connection[Any]) -> None:
    assert _rows(conn, "SELECT * FROM core.v_missing_utc_guard") == []


def test_the_replaced_objects_are_gone_and_the_six_argument_deal_quantity_is_the_one_used(
    conn: psycopg.Connection[Any],
) -> None:
    gone = _rows(
        conn,
        "SELECT p.oid::regprocedure::text FROM pg_proc p WHERE p.pronamespace = 'core'::regnamespace "
        "AND p.proname IN ('cutover_window', 'ticket_chain_head', 'ticket_effective_parent') "
        "OR p.oid::regprocedure::text = 'core.deal_quantity(text,numeric,numeric,numeric)'",
    )
    old_view = _rows(conn, "SELECT to_regclass('core.v_cutover_identity')")
    used = _rows(
        conn,
        "SELECT DISTINCT p.oid::regprocedure::text FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid "
        "JOIN pg_proc p ON p.oid = d.refobjid "
        "WHERE d.classid = 'pg_rewrite'::regclass AND p.proname = 'deal_quantity' "
        "AND r.ev_class = 'core.v_deal_offering'::regclass",
    )
    old_trigger = _rows(
        conn, "SELECT 1 FROM pg_trigger WHERE tgname = 'identity_link_rebuild' AND NOT tgisinternal"
    )
    assert gone == []
    assert old_view == [(None,)]
    assert used == [("core.deal_quantity(text,numeric,numeric,numeric,numeric,numeric)",)]
    assert old_trigger == []


def test_the_reporting_currency_is_usd_and_the_table_refuses_a_usd_row(
    conn: psycopg.Connection[Any],
) -> None:
    cols = [
        r[0]
        for r in _rows(
            conn,
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'fin' AND table_name = 'fx_rate' ORDER BY ordinal_position",
        )
    ]
    assert cols == ["currency", "rate_date", "rate_to_usd"]
    assert "USD" in _one(conn, "SELECT col_description('fin.fx_rate'::regclass, 3)")
    assert "USD" in _one(conn, "SELECT obj_description('fin.fx_rate'::regclass)")
    conn.execute("INSERT INTO fin.fx_rate VALUES ('EUR', '2026-01-01', 1.08)")  # type: ignore[arg-type]
    with pytest.raises(psycopg.errors.CheckViolation, match="fx_rate_not_usd"):
        conn.execute("INSERT INTO fin.fx_rate VALUES ('USD', '2026-01-01', 1)")  # type: ignore[arg-type]


def test_money_amounts_round_to_two_decimals(conn: psycopg.Connection[Any]) -> None:
    """The precision is numeric(18,2), deliberately: 12.345 is stored as 12.35."""
    _seed_identity(conn)
    conn.execute(  # type: ignore[arg-type]
        "INSERT INTO core.deal (source_system_id, source_key, source_identity_id) "
        "SELECT source_system_id, 'D-money', (SELECT source_identity_id FROM core.source_identity LIMIT 1) "
        "FROM core.source_system WHERE code = 's_crm'"
    )
    conn.execute(  # type: ignore[arg-type]
        "INSERT INTO core.sku (source_system_id, sku_code, name) "
        "SELECT source_system_id, 'SKU-M', 'Sku' FROM core.source_system WHERE code = 's_crm'"
    )
    conn.execute(  # type: ignore[arg-type]
        "INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, unit_code) "
        "SELECT d.deal_id, d.source_system_id, 'L-money', k.sku_id, 1, 'endpoint' FROM core.deal d, core.sku k "
        "WHERE d.source_key = 'D-money' AND k.sku_code = 'SKU-M'"
    )
    conn.execute(  # type: ignore[arg-type]
        "INSERT INTO fin.sold_line_price (sold_line_id, currency, total_amount, amount_basis) "
        "SELECT sold_line_id, 'USD', 12.345, 'annual' FROM core.sold_line WHERE source_key = 'L-money'"
    )
    assert str(_one(conn, "SELECT total_amount FROM fin.sold_line_price")) == "12.35"


def test_a_non_http_url_is_refused(conn: psycopg.Connection[Any]) -> None:
    _seed_identity(conn)
    with pytest.raises(psycopg.errors.CheckViolation, match="ticket_source_url_check"):
        conn.execute(
            "INSERT INTO core.ticket (source_system_id, source_key, source_url, opened_at) "
            "SELECT source_system_id, 'T-ftp', 'ftp://example/x', now() FROM core.source_system LIMIT 1"
        )


def test_an_alert_written_into_a_partition_queues_a_rebuild(conn: psycopg.Connection[Any]) -> None:
    _seed_identity(conn)
    conn.execute(
        "INSERT INTO core.alert_2026 (received_at, source_system_id, source_key, source_identity_id) "
        "SELECT '2026-07-01', s.source_system_id, 'AL-direct', i.source_identity_id "
        "FROM core.source_system s JOIN core.source_identity i USING (source_system_id) "
        "WHERE s.code = 's_crm' AND i.source_key = 'A1'"
    )
    queued = _one(
        conn,
        "SELECT count(*) FROM summary.rebuild_queue WHERE reason = 'alert insert' "
        "AND queued_xid = pg_current_xact_id()",
    )
    assert queued == 1


def test_claim_rebuild_hands_out_a_queued_row_once(conn: psycopg.Connection[Any]) -> None:
    _seed_identity(conn)
    conn.execute(
        "INSERT INTO core.alert_2026 (received_at, source_system_id, source_key, source_identity_id) "
        "SELECT '2026-07-01', s.source_system_id, 'AL-claim', i.source_identity_id "
        "FROM core.source_system s JOIN core.source_identity i USING (source_system_id) "
        "WHERE s.code = 's_crm' AND i.source_key = 'A1'"
    )
    first = _rows(conn, "SELECT scope FROM summary.claim_rebuild()")
    second = _rows(conn, "SELECT scope FROM summary.claim_rebuild()")
    assert first != []
    assert second == []


def test_merge_customer_moves_the_open_proposals_to_the_survivor(
    conn: psycopg.Connection[Any],
) -> None:
    _seed_identity(conn)
    conn.execute("INSERT INTO core.customer (display_name) VALUES ('Merge from'), ('Merge into')")
    # the same identity proposed to both: after the merge one open proposal remains
    conn.execute(
        "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status) "
        "SELECT i.source_identity_id, c.customer_id, 'name_suggested', 0.4, 'proposed' "
        "FROM core.source_identity i, core.customer c "
        "WHERE i.source_key = 'A1' AND c.display_name IN ('Merge from', 'Merge into')"
    )
    conn.execute(
        "SELECT core.merge_customer((SELECT customer_id FROM core.customer WHERE display_name = 'Merge from'), "
        "(SELECT customer_id FROM core.customer WHERE display_name = 'Merge into'), 'test')"
    )
    merged_into = _one(
        conn,
        "SELECT merged_into_customer_id = (SELECT customer_id FROM core.customer WHERE display_name = 'Merge into') "
        "FROM core.customer WHERE display_name = 'Merge from'",
    )
    proposals = _one(
        conn,
        "SELECT count(*) FROM core.identity_link l JOIN core.customer c USING (customer_id) "
        "WHERE l.link_status = 'proposed' AND l.valid_to IS NULL AND c.display_name IN ('Merge from', 'Merge into')",
    )
    assert merged_into is True
    assert proposals == 1


def test_feed_health_counts_only_failures_that_are_not_backfills_and_that_follow_the_last_success(
    conn: psycopg.Connection[Any],
) -> None:
    """Values, not text: a feed that never succeeded with one failed delta and one failed backfill reports 1;
    a feed with a success followed by two failed deltas reports 2."""
    conn.execute(
        "INSERT INTO core.source_system (code, name, domain) VALUES "  # type: ignore[arg-type]
        "('s_never', 'Never', 'crm'), ('s_after', 'After', 'crm')"
    )
    conn.execute(
        "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, expected_interval, late_after) "  # type: ignore[arg-type]
        "SELECT source_system_id, 'account', 'f', 'landing', interval '1 day', interval '2 days' "
        "FROM core.source_system WHERE code IN ('s_never', 's_after')"
    )
    conn.execute(
        "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, started_at, finished_at, rows_received) "  # type: ignore[arg-type]
        "SELECT s.source_system_id, 'account', v.kind, v.status, now() - v.ago, now() - v.ago + interval '1 minute', 1 "
        "FROM core.source_system s JOIN (VALUES "
        "('s_never', 'delta', 'failed', interval '5 hours'), ('s_never', 'backfill', 'failed', interval '4 hours'), "
        "('s_after', 'delta', 'succeeded', interval '6 hours'), ('s_after', 'delta', 'failed', interval '5 hours'), "
        "('s_after', 'delta', 'failed', interval '4 hours'), ('s_after', 'backfill', 'failed', interval '3 hours')"
        ") v(code, kind, status, ago) ON v.code = s.code"
    )
    got = _rows(
        conn,
        "SELECT source_system, health, consecutive_failures FROM landing.v_feed_health "
        "WHERE source_system IN ('s_never', 's_after') ORDER BY 1",
    )
    assert got == [("s_after", "failing", 2), ("s_never", "never_loaded", 1)]


def test_the_downgrade_is_refused() -> None:
    """Forward-fix only (README, 'Deploying migrations'): every revision's downgrade raises."""
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "head")
        with pytest.raises(NotImplementedError, match="forward-fix only"):
            command.downgrade(alembic_config(url), "b0001")


@pytest.mark.parametrize("old_id", ["0001", "0002", "0010"])
def test_a_database_stamped_by_the_squashed_chain_fails_loudly(old_id: str) -> None:
    """The nine old migrations used the ids 0001 to 0010; the new chain is b0001, b0002, so an old database is refused
    instead of being taken for a database at the new 0001/0002."""
    from alembic.util.exc import CommandError

    with throwaway_database() as url:
        with psycopg.connect(libpq_url(url)) as c:
            c.execute("CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY)")  # type: ignore[arg-type]
            c.execute("INSERT INTO alembic_version VALUES (%s)", (old_id,))
            c.commit()
        with pytest.raises(CommandError, match=f"Can't locate revision identified by '{old_id}'"):
            command.upgrade(alembic_config(url), "head")
