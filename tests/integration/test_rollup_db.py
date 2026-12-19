"""The daily rollup against PostgreSQL: exact rows, the queue, the cap, idempotence."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import date
from typing import Any

import pytest
from alembic import command
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from cem.config import Settings
from cem.db.transaction import transaction
from cem.summary.rollup import rollup_pass
from tests.integration.conftest import alembic_config, throwaway_database

pytestmark = pytest.mark.integration

TODAY = date(2026, 12, 10)  # yesterday: the 9th. The data starts on the 4th.

_SEED = """
INSERT INTO core.source_system (code, name, domain) VALUES
  ('tk', 'Ticketing', 'ticketing'), ('al', 'Alerting', 'alerting');
INSERT INTO core.source_identity (source_system_id, source_key)
SELECT source_system_id, 'ACC-' || code FROM core.source_system;

-- a migration chain: C1 (legacy hop) -> C2 (the one that counts, keeps C1's open time and effort)
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, norm_severity,
                         norm_status, time_worked_seconds)
SELECT s.source_system_id, 'C1', i.source_identity_id, '2026-12-04 08:00+00', 'problem', 'low', 'closed', 100
FROM core.source_system s JOIN core.source_identity i USING (source_system_id) WHERE s.code = 'tk';
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, norm_severity,
                         norm_status, time_worked_seconds, resolved_at, migrated_from_ticket_id, chain_depth)
SELECT s.source_system_id, 'C2', i.source_identity_id, '2026-12-06 08:00+00', 'problem', 'low', 'resolved', 200,
       '2026-12-06 12:00+00', (SELECT ticket_id FROM core.ticket WHERE source_key = 'C1'), 1
FROM core.source_system s JOIN core.source_identity i USING (source_system_id) WHERE s.code = 'tk';

INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, norm_severity,
                         norm_status, acknowledged_at, first_response_at, resolved_at, closed_at, time_worked_seconds,
                         is_audit_mode)
SELECT s.source_system_id, k.key, i.source_identity_id, k.opened::timestamptz, 'incident', 'high', k.status,
       k.ack::timestamptz, k.first::timestamptz, k.resolved::timestamptz, k.closed::timestamptz, k.worked, k.audit
FROM core.source_system s JOIN core.source_identity i USING (source_system_id),
(VALUES
  ('T1', '2026-12-05 10:00+00', 'closed', '2026-12-05 10:10+00', '2026-12-05 11:00+00',
         '2026-12-06 10:00+00', '2026-12-07 10:00+00', 1800, false),
  ('T2', '2026-12-06 09:00+00', 'new', NULL, NULL, NULL, NULL, NULL, false),
  ('T3', '2026-12-05 12:00+00', 'cancelled', NULL, NULL, NULL, NULL, NULL, false),
  ('A1', '2026-12-05 15:00+00', 'new', NULL, NULL, NULL, NULL, NULL, true)
) k(key, opened, status, ack, first, resolved, closed, worked, audit)
WHERE s.code = 'tk';

INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id, norm_severity,
                        disposition, disposition_at)
SELECT k.received::timestamptz, s.source_system_id, k.key, i.source_identity_id, k.sev, k.disp, k.disp_at::timestamptz
FROM core.source_system s JOIN core.source_identity i USING (source_system_id),
(VALUES
  ('a1', '2026-12-05 10:00:00+00', 'high', 'routed_to_customer', '2026-12-05 10:00:02+00'),
  ('a2', '2026-12-05 11:00:00+00', 'high', 'excluded_by_rule', '2026-12-05 11:00:01+00'),
  ('a3', '2026-12-05 12:00:00+00', 'low', 'pending', NULL),
  ('a4', '2026-12-05 11:30:00+00', 'high', 'handed_to_person', '2026-12-05 11:30:10+00'),
  ('a5', '2026-12-07 23:59:59+00', 'high', 'closed_by_automation', '2026-12-08 00:00:09+00')
) k(key, received, sev, disp, disp_at)
WHERE s.code = 'al';

INSERT INTO core.alert_step (alert_id, alert_received_at, step_seq, step_kind, outcome, started_at, ended_at)
SELECT a.alert_id, a.received_at, k.seq, k.kind, k.outcome, k.started::timestamptz, k.ended::timestamptz
FROM core.alert a JOIN (VALUES
  ('a1', 1, 'enrichment', 'succeeded', '2026-12-05 10:00:00+00', '2026-12-05 10:00:01+00'),
  ('a1', 2, 'routing', 'succeeded', '2026-12-05 10:00:01+00', '2026-12-05 10:00:02.5+00'),
  ('a2', 1, 'enrichment', 'succeeded', '2026-12-05 11:00:00+00', '2026-12-05 11:00:03+00'),
  ('a3', 1, 'enrichment', 'failed', '2026-12-05 12:00:00+00', NULL),
  ('a5', 1, 'enrichment', 'succeeded', '2026-12-07 23:59:59+00', '2026-12-08 00:00:01+00')
) k(key, seq, kind, outcome, started, ended) ON k.key = a.source_key;

UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL;  -- the triggers' own rows
"""

_TICKETS = (
    "SELECT activity_date::text, norm_class, norm_severity, opened_count, top_level_opened_count, "
    "resolved_count, closed_count, open_backlog_count, sum_ack_seconds, sum_first_response_seconds, "
    "sum_resolve_seconds, sum_time_worked_seconds, audit_mode_opened_count "
    "FROM summary.ticket_daily ORDER BY activity_date, norm_class"
)
_ALERTS = (
    "SELECT activity_date::text, norm_severity, received_count, routed_to_customer_count, "
    "excluded_by_rule_count, closed_by_automation_count, handed_to_person_count, pending_count, "
    "sum_to_disposition_ms FROM summary.alert_daily ORDER BY activity_date, norm_severity"
)
_STEPS = (
    "SELECT activity_date::text, step_kind, outcome, step_count, sum_duration_ms, max_duration_ms "
    "FROM summary.alert_step_daily ORDER BY activity_date, step_kind, outcome"
)

EXPECTED_TICKETS = [
    ("2026-12-04", "problem", "low", 1, 1, 0, 0, 1, 0, 0, 0, 0, 0),
    ("2026-12-05", "incident", "high", 2, 2, 0, 0, 1, 600, 3600, 0, 0, 1),
    ("2026-12-05", "problem", "low", 0, 0, 0, 0, 1, 0, 0, 0, 0, 0),
    ("2026-12-06", "incident", "high", 1, 1, 1, 0, 1, 0, 0, 86400, 1800, 0),
    ("2026-12-06", "problem", "low", 0, 0, 1, 0, 0, 0, 0, 187200, 300, 0),
    ("2026-12-07", "incident", "high", 0, 0, 0, 1, 1, 0, 0, 0, 0, 0),
    ("2026-12-08", "incident", "high", 0, 0, 0, 0, 1, 0, 0, 0, 0, 0),
    ("2026-12-09", "incident", "high", 0, 0, 0, 0, 1, 0, 0, 0, 0, 0),
]
EXPECTED_ALERTS = [
    ("2026-12-05", "high", 3, 1, 1, 0, 1, 0, 13000),
    ("2026-12-05", "low", 1, 0, 0, 0, 0, 1, 0),
    ("2026-12-07", "high", 1, 0, 0, 1, 0, 0, 10000),
]
EXPECTED_STEPS = [
    ("2026-12-05", "enrichment", "failed", 1, 0, 0),
    ("2026-12-05", "enrichment", "succeeded", 2, 4000, 3000),
    ("2026-12-05", "routing", "succeeded", 1, 1500, 1500),
    ("2026-12-07", "enrichment", "succeeded", 1, 2000, 2000),
]


@pytest.fixture
async def eng() -> AsyncIterator[AsyncEngine]:
    """A database of its own per test, migrated and seeded."""
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "head")
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        async with transaction(engine, "test") as conn:
            for stmt in _SEED.split(";\n"):
                if stmt.strip():
                    await conn.execute(text(stmt))
        yield engine
        await engine.dispose()


def _settings(**kw: object) -> Settings:
    return Settings(_env_file=None, **kw)  # type: ignore[call-arg]


async def _rows(engine: AsyncEngine, sql: str) -> list[tuple[object, ...]]:
    async with transaction(engine, "test") as conn:
        return [tuple(r) for r in (await conn.execute(text(sql))).all()]


async def _days(engine: AsyncEngine, table: str) -> list[str]:
    rows = await _rows(
        engine,
        f"SELECT day::text FROM summary.day_state WHERE summary_table = '{table}' "  # noqa: S608
        "AND status = 'complete' AND completed_at IS NOT NULL ORDER BY day",
    )
    return [r[0] for r in rows]  # type: ignore[misc]


async def _sql(engine: AsyncEngine, sql: str) -> None:
    async with transaction(engine, "test") as conn:
        await conn.execute(text(sql))


async def _drain_queue(engine: AsyncEngine) -> None:
    await _sql(
        engine, "UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL"
    )


async def test_pass_writes_exact_rows_and_marks_days_complete(eng: AsyncEngine) -> None:
    results = await rollup_pass(eng, _settings(), today=TODAY)

    assert await _rows(eng, _TICKETS) == EXPECTED_TICKETS
    assert await _rows(eng, _ALERTS) == EXPECTED_ALERTS
    assert await _rows(eng, _STEPS) == EXPECTED_STEPS
    assert await _days(eng, "ticket_daily") == [f"2026-12-0{n}" for n in range(4, 10)]
    assert await _days(eng, "alert_daily") == [f"2026-12-0{n}" for n in range(5, 10)]
    assert await _days(eng, "alert_step_daily") == [f"2026-12-0{n}" for n in range(5, 10)]
    assert [(r.table, r.days_built, r.rows_written) for r in results] == [
        ("ticket_daily", 6, 8),
        ("alert_daily", 5, 3),
        ("alert_step_daily", 5, 4),
    ]


async def test_rerun_is_idempotent_and_today_is_not_built(eng: AsyncEngine) -> None:
    await rollup_pass(eng, _settings(), today=TODAY)
    again = await rollup_pass(eng, _settings(), today=TODAY)

    assert await _rows(eng, _TICKETS) == EXPECTED_TICKETS
    assert await _rows(eng, _ALERTS) == EXPECTED_ALERTS
    assert await _rows(eng, _STEPS) == EXPECTED_STEPS
    # only the 3 lookback days are redone, never the 10th
    assert [(r.table, r.days_built) for r in again] == [
        ("ticket_daily", 3),
        ("alert_daily", 3),
        ("alert_step_daily", 3),
    ]
    assert "2026-12-10" not in await _days(eng, "ticket_daily")


async def test_single_table_option(eng: AsyncEngine) -> None:
    results = await rollup_pass(eng, _settings(), only="alert_daily", today=TODAY)
    assert [r.table for r in results] == ["alert_daily"]
    assert await _rows(eng, _TICKETS) == []
    assert await _rows(eng, _ALERTS) == EXPECTED_ALERTS


async def test_all_day_queue_row_rebuilds_a_complete_day_and_is_marked(eng: AsyncEngine) -> None:
    await rollup_pass(eng, _settings(), today=TODAY)
    # the triggers queue their own rows for this change; drain them so only our row drives the rebuild
    await _sql(eng, "UPDATE core.ticket SET norm_status = 'cancelled' WHERE source_key = 'T2'")
    await _drain_queue(eng)

    await rollup_pass(eng, _settings(), only="ticket_daily", today=TODAY)
    sixth = "SELECT open_backlog_count FROM summary.ticket_daily WHERE activity_date = '2026-12-06' AND norm_class = 'incident'"
    assert await _rows(eng, sixth) == [(1,)]  # the 6th is outside the lookback: not rebuilt

    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) "
        "VALUES ('ticket_all_day', '2026-12-06', 'test'), ('all_sold', NULL, 'test')",
    )
    results = await rollup_pass(eng, _settings(), only="ticket_daily", today=TODAY)

    assert results[0].queue_claimed == 1
    assert results[0].days_built == 4  # the 6th .. the 9th
    assert await _rows(eng, sixth) == [(0,)]  # T2 is cancelled now: no longer backlog
    left = await _rows(
        eng,
        "SELECT scope, processed_at IS NOT NULL FROM summary.rebuild_queue "
        "WHERE reason = 'test' ORDER BY scope",
    )
    assert left == [("all_sold", False), ("ticket_all_day", True)]  # not our scope: untouched


async def test_cap_queues_a_continuation_row_and_progress_continues(eng: AsyncEngine) -> None:
    settings = _settings(rollup_max_days=3, rollup_lookback_days=0)

    first = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert first[0].days_built == 3
    assert first[0].capped
    # yesterday first, then the oldest never-built days
    assert await _days(eng, "ticket_daily") == ["2026-12-04", "2026-12-05", "2026-12-09"]
    queued = await _rows(
        eng,
        "SELECT scope, from_day::text, processed_at IS NULL FROM summary.rebuild_queue "
        "WHERE reason = 'rollup_cap_continuation'",
    )
    assert queued == [("ticket_all_day", "2026-12-06", True)]

    second = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert second[0].queue_claimed == 1
    assert await _days(eng, "ticket_daily") == [f"2026-12-0{n}" for n in (4, 5, 6, 7, 9)]

    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert await _days(eng, "ticket_daily") == [f"2026-12-0{n}" for n in range(4, 10)]
    assert await _rows(eng, _TICKETS) == EXPECTED_TICKETS


_OLD_ALERT = """
INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id, norm_severity,
                        disposition, disposition_at)
SELECT '2026-12-02 10:00+00', s.source_system_id, 'old', i.source_identity_id, 'high', 'pending', NULL
FROM core.source_system s JOIN core.source_identity i USING (source_system_id) WHERE s.code = 'al';
INSERT INTO core.alert_step (alert_id, alert_received_at, step_seq, step_kind, outcome, started_at, ended_at)
SELECT alert_id, received_at, 1, 'enrichment', 'succeeded', received_at, received_at + interval '1 second'
FROM core.alert WHERE source_key = 'old'
"""


async def test_an_older_alert_builds_its_day_in_both_alert_tables(eng: AsyncEngine) -> None:
    await rollup_pass(eng, _settings(), today=TODAY)
    assert (await _days(eng, "alert_step_daily"))[0] == "2026-12-05"
    for stmt in _OLD_ALERT.split(";\n"):  # the trigger queues an alert_day row for the 2nd
        await _sql(eng, stmt)

    await rollup_pass(eng, _settings(), today=TODAY)

    assert (await _days(eng, "alert_daily"))[0] == "2026-12-02"
    assert (await _days(eng, "alert_step_daily"))[0] == "2026-12-02"
    steps = await _rows(
        eng,
        "SELECT step_count FROM summary.alert_step_daily WHERE activity_date = '2026-12-02'",
    )
    assert steps == [(1,)]


async def test_a_queue_row_without_a_from_day_rebuilds_from_the_first_record(
    eng: AsyncEngine,
) -> None:
    await rollup_pass(eng, _settings(), today=TODAY)
    for stmt in _OLD_ALERT.split(";\n"):
        await _sql(eng, stmt)
    await _drain_queue(eng)  # only the whole-history row drives this one
    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) "
        "VALUES ('alert_all_day', NULL, 'test')",
    )

    await rollup_pass(eng, _settings(), only="alert_daily", today=TODAY)

    assert (await _days(eng, "alert_daily"))[0] == "2026-12-02"


async def test_a_bogus_queued_from_day_is_clamped_to_the_first_record(eng: AsyncEngine) -> None:
    await rollup_pass(eng, _settings(), today=TODAY)
    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) "
        "VALUES ('alert_all_day', '1970-01-01', 'test')",
    )

    results = await rollup_pass(eng, _settings(), only="alert_daily", today=TODAY)

    assert results[0].days_built == 5  # the 5th .. the 9th, not fifty years
    assert (await _days(eng, "alert_daily"))[0] == "2026-12-05"


# ---- identity-scoped rebuilds ---------------------------------------------------------------------

_SECOND_IDENTITY = """
INSERT INTO core.source_identity (source_system_id, source_key)
SELECT source_system_id, 'ACC-B' FROM core.source_system WHERE code = 'tk';
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, norm_severity,
                         norm_status)
SELECT s.source_system_id, 'B1', i.source_identity_id, '2026-12-05 09:00+00', 'incident', 'high', 'new'
FROM core.source_system s JOIN core.source_identity i USING (source_system_id)
WHERE s.code = 'tk' AND i.source_key = 'ACC-B';
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, norm_severity,
                         norm_status)
SELECT s.source_system_id, 'N1', NULL, '2026-12-05 09:30+00', 'incident', 'high', 'new'
FROM core.source_system s WHERE s.code = 'tk'
"""

_BY_IDENTITY = (
    "SELECT COALESCE(i.source_key, '-'), d.activity_date::text, d.norm_severity, d.opened_count, "
    "d.open_backlog_count FROM summary.ticket_daily d "
    "LEFT JOIN core.source_identity i USING (source_identity_id) "
    "WHERE d.norm_class = 'incident' ORDER BY 1, 2, 3"
)


async def _seed_second_identity(engine: AsyncEngine) -> None:
    for stmt in _SECOND_IDENTITY.split(";\n"):
        await _sql(engine, stmt)
    await _drain_queue(engine)


async def _queue_state(engine: AsyncEngine) -> list[tuple[object, ...]]:
    return await _rows(
        engine,
        "SELECT scope, i.source_key, from_day::text, reason, processed_at IS NOT NULL "
        "FROM summary.rebuild_queue q LEFT JOIN core.source_identity i USING (source_identity_id) "
        "WHERE reason NOT LIKE '% insert' ORDER BY rebuild_id",
    )


async def test_an_edit_to_one_identitys_old_ticket_rebuilds_only_that_identity(
    eng: AsyncEngine,
) -> None:
    settings = _settings(rollup_lookback_days=0)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    # sentinels: rows the rebuild would overwrite if it touched the identity or the no-identity target
    await _sql(
        eng,
        "UPDATE summary.ticket_daily d SET sum_ack_seconds = 777 FROM core.source_identity i "
        "WHERE i.source_identity_id = d.source_identity_id AND i.source_key = 'ACC-B'",
    )
    await _sql(
        eng,
        "UPDATE summary.ticket_daily SET sum_ack_seconds = 888 WHERE source_identity_id IS NULL",
    )
    await _drain_queue(eng)
    complete_before = await _days(eng, "ticket_daily")

    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'")
    results = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)

    sentinel = await _rows(
        eng,
        "SELECT COALESCE(i.source_key, '-'), count(*), min(sum_ack_seconds), max(sum_ack_seconds) "
        "FROM summary.ticket_daily d LEFT JOIN core.source_identity i USING (source_identity_id) "
        "WHERE d.source_identity_id IS NULL OR i.source_key = 'ACC-B' GROUP BY 1 ORDER BY 1",
    )
    assert sentinel == [("-", 5, 888, 888), ("ACC-B", 5, 777, 777)]  # untouched
    a_rows = await _rows(
        eng,
        "SELECT activity_date::text, norm_severity, opened_count, open_backlog_count "
        "FROM summary.ticket_daily d JOIN core.source_identity i USING (source_identity_id) "
        "WHERE i.source_key = 'ACC-tk' AND norm_class = 'incident' AND activity_date >= '2026-12-06' "
        "ORDER BY 1, 2",
    )
    assert a_rows == [  # T2 is now 'low' (T1 stays 'high': resolved on the 6th, closed on the 7th)
        ("2026-12-06", "high", 0, 0),
        ("2026-12-06", "low", 1, 1),
        ("2026-12-07", "high", 0, 0),
        ("2026-12-07", "low", 0, 1),
        ("2026-12-08", "low", 0, 1),
        ("2026-12-09", "low", 0, 1),
    ]
    assert await _days(eng, "ticket_daily") == complete_before  # day_state untouched
    queued = await _queue_state(eng)
    assert queued and all(q[4] for q in queued)  # every queue row of the edit is processed
    r = results[0]
    assert r.days_built == 0  # no full day: the gap-free history and a zero lookback
    assert r.target_days_built == 4  # T2 opened on the 6th: the 6th .. the 9th
    assert r.queue_claimed == 1
    assert r.targets_left == 0


async def test_an_edit_to_a_ticket_without_an_identity_rebuilds_only_the_no_identity_rows(
    eng: AsyncEngine,
) -> None:
    settings = _settings(rollup_lookback_days=0)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _sql(
        eng,
        "UPDATE summary.ticket_daily SET sum_ack_seconds = 777 WHERE source_identity_id IS NOT NULL",
    )
    await _drain_queue(eng)

    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'N1'")
    results = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)

    rows = await _rows(
        eng,
        "SELECT activity_date::text, norm_severity, opened_count, open_backlog_count, sum_ack_seconds "
        "FROM summary.ticket_daily WHERE source_identity_id IS NULL ORDER BY 1, 2",
    )
    assert rows == [
        ("2026-12-05", "low", 1, 1, 0),
        ("2026-12-06", "low", 0, 1, 0),
        ("2026-12-07", "low", 0, 1, 0),
        ("2026-12-08", "low", 0, 1, 0),
        ("2026-12-09", "low", 0, 1, 0),
    ]
    other = await _rows(
        eng,
        "SELECT count(*) FILTER (WHERE sum_ack_seconds = 777), count(*) "
        "FROM summary.ticket_daily WHERE source_identity_id IS NOT NULL",
    )
    assert other[0][0] == other[0][1] > 0  # every identity row untouched
    assert results[0].target_days_built == 5 and results[0].days_built == 0
    assert all(q[4] for q in await _queue_state(eng))


async def test_the_target_budget_splits_a_rebuild_and_queues_a_continuation(
    eng: AsyncEngine,
) -> None:
    settings = _settings(rollup_lookback_days=0, rollup_max_target_days=2)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(
        eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T1'"
    )  # from the 5th

    first = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)

    assert (first[0].target_days_built, first[0].targets_left) == (2, 1)
    state = await _queue_state(eng)
    assert state == [
        ("ticket_day", "ACC-tk", "2026-12-05", "ticket update", True),
        ("ticket_day", "ACC-tk", "2026-12-07", "rollup_cap_continuation", False),
    ]
    second = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert (second[0].target_days_built, second[0].targets_left) == (2, 1)  # the 7th, 8th
    third = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert (third[0].target_days_built, third[0].targets_left) == (1, 0)  # the 9th: done
    fourth = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert (fourth[0].target_days_built, fourth[0].targets_left) == (0, 0)
    assert all(q[4] for q in await _queue_state(eng))


async def test_targets_are_served_oldest_waiting_first_and_the_rest_wait_untouched(
    eng: AsyncEngine,
) -> None:
    settings = _settings(rollup_lookback_days=0, rollup_max_target_days=4)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B1'")
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'")

    results = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)

    # B (queued first): the 5th .. the 9th is 5 days, the budget is 4: it continues, T's identity waits
    assert (results[0].target_days_built, results[0].targets_left) == (4, 2)
    state = await _queue_state(eng)
    assert [(q[1], q[2], q[3], q[4]) for q in state] == [
        ("ACC-B", "2026-12-05", "ticket update", True),
        ("ACC-tk", "2026-12-06", "ticket update", False),
        ("ACC-B", "2026-12-09", "rollup_cap_continuation", False),
    ]


# ---- the backlog rule -----------------------------------------------------------------------------

_BACKLOG_TICKETS = """
INSERT INTO core.source_identity (source_system_id, source_key)
SELECT source_system_id, 'ACC-F8' FROM core.source_system WHERE code = 'tk';
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, norm_severity,
                         norm_status, closed_at)
SELECT s.source_system_id, k.key, i.source_identity_id, '2026-12-05 10:00+00', k.cls, 'low', k.status,
       k.closed::timestamptz
FROM core.source_system s JOIN core.source_identity i USING (source_system_id),
(VALUES
  ('F-NOTIME', 'request', 'closed', NULL),                         -- not open, no end time: never backlog
  ('F-CANCEL', 'change', 'cancelled', '2026-12-07 12:00+00'),      -- backlog until its closed_at
  ('F-OPEN', 'task', 'in_progress', NULL)                          -- open: backlog every day
) k(key, cls, status, closed)
WHERE s.code = 'tk' AND i.source_key = 'ACC-F8'
"""


async def test_the_backlog_rule_for_closed_cancelled_and_open_tickets(eng: AsyncEngine) -> None:
    for stmt in _BACKLOG_TICKETS.split(";\n"):
        await _sql(eng, stmt)
    await _drain_queue(eng)

    await rollup_pass(eng, _settings(), only="ticket_daily", today=TODAY)

    rows = await _rows(
        eng,
        "SELECT norm_class, activity_date::text, open_backlog_count, closed_count "
        "FROM summary.ticket_daily d JOIN core.source_identity i USING (source_identity_id) "
        "WHERE i.source_key = 'ACC-F8' ORDER BY 1, 2",
    )
    assert rows == [
        ("change", "2026-12-05", 1, 0),  # cancelled, closed_at on the 7th: counted until then
        ("change", "2026-12-06", 1, 0),
        ("change", "2026-12-07", 0, 1),  # ended before the end of the 7th
        ("request", "2026-12-05", 0, 0),  # closed with no end time: left out of every day
        ("task", "2026-12-05", 1, 0),
        ("task", "2026-12-06", 1, 0),
        ("task", "2026-12-07", 1, 0),
        ("task", "2026-12-08", 1, 0),
        ("task", "2026-12-09", 1, 0),
    ]


async def test_closing_a_ticket_with_no_times_queues_its_open_day_and_the_rebuild_matches_a_rebuild_from_scratch(
    eng: AsyncEngine,
) -> None:
    """R4-2: a ticket with neither resolved_at nor closed_at counts in the backlog on every day while its status
    is open, so the status change must reach back to the open day (migration b0003), else the built days older
    than the lookback keep the old answer and a from-scratch rebuild disagrees."""
    settings = _settings(rollup_lookback_days=0)
    for stmt in _BACKLOG_TICKETS.split(";\n"):
        await _sql(eng, stmt)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    backlog = (
        "SELECT activity_date::text, open_backlog_count FROM summary.ticket_daily d "
        "JOIN core.source_identity i USING (source_identity_id) "
        "WHERE i.source_key = 'ACC-F8' AND norm_class = 'task' ORDER BY 1"
    )
    assert [r[1] for r in await _rows(eng, backlog)] == [1, 1, 1, 1, 1]  # the 5th .. the 9th

    await _sql(eng, "UPDATE core.ticket SET norm_status = 'closed' WHERE source_key = 'F-OPEN'")
    queued = await _rows(
        eng,
        "SELECT from_day::text FROM summary.rebuild_queue q JOIN core.source_identity i "
        "USING (source_identity_id) WHERE processed_at IS NULL AND i.source_key = 'ACC-F8'",
    )
    assert queued == [("2026-12-05",)]  # its open day, not today
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    incremental = await _rows(eng, _TICKETS_ALL)
    assert await _rows(eng, backlog) == [
        ("2026-12-05", 0)
    ]  # later days have nothing to show: not written

    await _sql(eng, "DELETE FROM summary.ticket_daily")
    await _sql(eng, "DELETE FROM summary.day_state WHERE summary_table = 'ticket_daily'")
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert await _rows(eng, _TICKETS_ALL) == incremental  # a rebuild gives the same answer


_TICKETS_ALL = (
    "SELECT COALESCE(i.source_key, '-'), d.activity_date::text, d.norm_class, d.norm_severity, "
    "d.opened_count, d.resolved_count, d.closed_count, d.open_backlog_count "
    "FROM summary.ticket_daily d LEFT JOIN core.source_identity i USING (source_identity_id) "
    "ORDER BY 1, 2, 3, 4"
)


# ---- crossover, failing targets, batched claims -----------------------------------------------------


async def test_days_many_targets_want_are_built_in_full_and_dropped_from_the_targets(
    eng: AsyncEngine,
) -> None:
    settings = _settings(rollup_lookback_days=0, rollup_target_crossover=2)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(
        eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B1'"
    )  # the 5th
    await _sql(
        eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'"
    )  # the 6th

    (r,) = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)

    # the 6th .. the 9th are wanted by both identities: four full days; only B's 5th is left to its target
    assert (r.days_built, r.crossover_days, r.target_days_built, r.targets_left) == (4, 4, 1, 0)
    assert r.queue_claimed == 2
    assert all(q[4] for q in await _queue_state(eng))
    severities = await _rows(
        eng,
        "SELECT d.activity_date::text, i.source_key, d.norm_severity FROM summary.ticket_daily d "
        "JOIN core.source_identity i USING (source_identity_id) "
        "WHERE i.source_key IN ('ACC-B', 'ACC-tk') AND d.norm_class = 'incident' "
        "AND d.activity_date IN ('2026-12-05', '2026-12-09') ORDER BY 1, 2, 3",
    )
    assert ("2026-12-05", "ACC-B", "low") in severities
    assert ("2026-12-09", "ACC-tk", "low") in severities


async def test_a_failing_target_is_logged_goes_to_the_back_and_does_not_block_the_others(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cem.summary import rollup
    from cem.summary.rollup import RollupFailedError

    settings = _settings(rollup_lookback_days=0)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B1'")
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'")
    bad = (
        await _rows(
            eng, "SELECT source_identity_id FROM core.source_identity WHERE source_key = 'ACC-B'"
        )
    )[0][0]

    real = rollup._build_target_day

    async def flaky(conn: Any, spec: Any, day: date, identity_id: int | None) -> int:
        if identity_id == bad:
            raise ValueError("boom")
        return await real(conn, spec, day, identity_id)

    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup, "_build_target_day", flaky)
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: events.append((event, kw)))
    with pytest.raises(RollupFailedError) as info:
        await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert info.value.tables == ["ticket_daily"]
    failed = [kw for event, kw in events if event == "rollup_target_failed"]
    assert [(k["table"], k["identity_id"], k["error_type"]) for k in failed] == [
        ("ticket_daily", bad, "ValueError")
    ]
    state = await _queue_state(eng)
    # B built nothing and failed at its first day: its row is claimed and one continuation from that day goes to
    # the back of the line (a new rebuild_id); tk is done
    assert [(q[1], q[4]) for q in state[-3:]] == [
        ("ACC-B", True),
        ("ACC-tk", True),
        ("ACC-B", False),
    ]
    assert state[-1][3] == "rollup_cap_continuation"
    assert state[-1][2] == "2026-12-05"
    low = await _rows(
        eng,
        "SELECT count(*) FROM summary.ticket_daily d JOIN core.source_identity i USING (source_identity_id) "
        "WHERE i.source_key = 'ACC-tk' AND d.norm_severity = 'low' AND d.norm_class = 'incident'",
    )
    assert low[0][0] == 4  # the other target was built: the 6th .. the 9th

    monkeypatch.setattr(rollup, "_build_target_day", real)  # fixed: the next pass finishes it
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert all(q[4] for q in await _queue_state(eng))


async def test_finished_targets_are_claimed_together_and_a_continuation_with_its_own_claim(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cem.summary import rollup

    settings = _settings(rollup_lookback_days=0)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B1'")
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'")
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'N1'")

    claims: list[int] = []
    real = rollup._claim

    async def counting(conn: Any, ids: Any) -> None:
        claims.append(len(ids))
        await real(conn, ids)

    monkeypatch.setattr(rollup, "_claim", counting)
    (r,) = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert r.queue_claimed == 3 and r.targets_finished == 3
    assert claims == [3]  # three finished targets, one UPDATE


_THIRD_IDENTITY = """
INSERT INTO core.source_identity (source_system_id, source_key)
SELECT source_system_id, 'ACC-C' FROM core.source_system WHERE code = 'tk';
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, norm_severity,
                         norm_status)
SELECT s.source_system_id, 'C-1', i.source_identity_id, '2026-12-05 11:00+00', 'incident', 'high', 'new'
FROM core.source_system s JOIN core.source_identity i USING (source_system_id)
WHERE s.code = 'tk' AND i.source_key = 'ACC-C'
"""


async def test_a_crossover_pass_advances_the_targets_it_covered_and_the_bulk_change_converges(
    eng: AsyncEngine,
) -> None:
    """R5-1: B, C (from the 5th) and tk (from the 6th) are queued. Room 2, budget 3: the 5th and 6th are built in
    full, B builds the 7th..9th, C and tk do not fit the budget but their leading days were built, so their
    rows are claimed and one continuation each starts on the 7th, in queue order. The next pass promotes the
    7th and 8th (not the 5th and 6th again) and the rest finishes. The result equals a rebuild from scratch."""
    settings = _settings(
        rollup_lookback_days=0,
        rollup_max_days=2,
        rollup_max_target_days=3,
        rollup_target_crossover=2,
    )
    await _seed_second_identity(eng)
    for stmt in _THIRD_IDENTITY.split(";\n"):
        await _sql(eng, stmt)
    await rollup_pass(eng, _settings(rollup_lookback_days=0), only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    for key in ("B1", "C-1", "T2"):
        await _sql(eng, f"UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = '{key}'")  # noqa: S608

    (r1,) = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)

    assert (r1.crossover_days, r1.targets_advanced, r1.targets_finished) == (2, 2, 1)
    assert (r1.target_days_built, r1.targets_left, r1.queue_head) == (3, 2, None)
    assert r1.queue_claimed == 3
    assert await _queue_state(eng) == [
        ("ticket_day", "ACC-B", "2026-12-05", "ticket update", True),
        ("ticket_day", "ACC-C", "2026-12-05", "ticket update", True),
        ("ticket_day", "ACC-tk", "2026-12-06", "ticket update", True),
        ("ticket_day", "ACC-C", "2026-12-07", "rollup_crossover_continuation", False),
        ("ticket_day", "ACC-tk", "2026-12-07", "rollup_crossover_continuation", False),
    ]

    (r2,) = await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert (r2.crossover_days, r2.targets_advanced, r2.targets_left) == (2, 0, 0)  # the 7th, 8th
    assert (r2.target_days_built, r2.targets_finished) == (2, 2)  # the 9th for C and for tk
    assert all(q[4] for q in await _queue_state(eng))
    incremental = await _rows(eng, _TICKETS_ALL)

    await _sql(eng, "DELETE FROM summary.ticket_daily")
    await _sql(eng, "DELETE FROM summary.day_state WHERE summary_table = 'ticket_daily'")
    await rollup_pass(eng, _settings(rollup_lookback_days=0), only="ticket_daily", today=TODAY)
    assert await _rows(eng, _TICKETS_ALL) == incremental


async def test_a_failing_oversized_first_target_does_not_take_the_budget_from_the_others(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R5-minors 2: B (5 days) alone exceeds the budget of 4 and fails (a lock timeout, retried once). The
    rest of the budget is planned again without it, so tk's 4 days still run; B goes to the back of the line and the table's
    result (with its failure) still reports what the pass did."""
    import psycopg
    from sqlalchemy.exc import OperationalError

    from cem.summary import rollup

    settings = _settings(rollup_lookback_days=0, rollup_max_target_days=4)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B1'")
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'")
    bad = (
        await _rows(
            eng, "SELECT source_identity_id FROM core.source_identity WHERE source_key = 'ACC-B'"
        )
    )[0][0]
    real = rollup._build_target_day
    attempts: list[date] = []

    async def timing_out(conn: Any, spec: Any, day: date, identity_id: int | None) -> int:
        if identity_id == bad:
            attempts.append(day)
            inner = psycopg.OperationalError("canceling statement due to lock timeout")
            inner.sqlstate = "55P03"  # type: ignore[attr-defined]
            raise OperationalError("stmt", {}, inner)
        return await real(conn, spec, day, identity_id)

    monkeypatch.setattr(rollup, "_build_target_day", timing_out)
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: None)
    results, failed = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)

    assert [name for name, _ in failed] == ["ticket_daily"]
    assert (
        attempts == [date(2026, 12, 5)] * 2
    )  # one retry of the first day, then the target is given up
    (r,) = results
    assert len(r.failures) == 1
    assert (r.target_days_built, r.targets_finished, r.targets_left) == (4, 1, 1)
    state = await _queue_state(eng)
    # tk is done; B is claimed with one continuation from its failing day (the back of the line)
    assert [(q[1], q[4]) for q in state[-3:]] == [
        ("ACC-B", True),
        ("ACC-tk", True),
        ("ACC-B", False),
    ]
    assert (state[-1][2], state[-1][3]) == ("2026-12-05", "rollup_cap_continuation")
    # B (failed) is the only waiting target, and it was planned: no unreached target, so no queue head
    assert r.queue_head is None


async def _failing_identity_pass(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch, settings: Settings, *, fail_from: date
) -> Any:
    """B's days from ``fail_from`` on time out (retried once, then B is given up); one ticket_daily pass."""
    import psycopg
    from sqlalchemy.exc import OperationalError

    from cem.summary import rollup

    await _seed_second_identity(eng)
    for stmt in _THIRD_IDENTITY.split(";\n"):
        await _sql(eng, stmt)
    await rollup_pass(eng, _settings(rollup_lookback_days=0), only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    for key in ("B1", "T2", "C-1"):  # queue order: B, tk, C
        await _sql(eng, f"UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = '{key}'")  # noqa: S608
    bad = (
        await _rows(
            eng, "SELECT source_identity_id FROM core.source_identity WHERE source_key = 'ACC-B'"
        )
    )[0][0]
    real = rollup._build_target_day

    async def timing_out(conn: Any, spec: Any, day: date, identity_id: int | None) -> int:
        if identity_id == bad and day >= fail_from:
            inner = psycopg.OperationalError("canceling statement due to statement timeout")
            inner.sqlstate = "57014"  # type: ignore[attr-defined]
            raise OperationalError("stmt", {}, inner)
        return await real(conn, spec, day, identity_id)

    monkeypatch.setattr(rollup, "_build_target_day", timing_out)
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: None)
    results, _failed = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    (r,) = results
    return r


async def test_a_persistently_failing_target_does_not_pin_the_queue_head(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B6-1: B (the oldest queue row) fails its first day every pass. The queue head is the oldest row of a
    target the pass did not reach (C), not B's, so it can move while B keeps failing."""
    settings = _settings(rollup_lookback_days=0, rollup_max_target_days=4)
    r = await _failing_identity_pass(eng, monkeypatch, settings, fail_from=date(2026, 12, 1))
    assert len(r.failures) == 1
    c_row = (
        await _rows(
            eng,
            "SELECT min(rebuild_id) FROM summary.rebuild_queue q JOIN core.source_identity i "
            "USING (source_identity_id) WHERE processed_at IS NULL AND i.source_key = 'ACC-C'",
        )
    )[0][0]
    assert r.queue_head == c_row


async def test_days_built_before_a_late_failure_are_charged_to_the_budget(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B6-1 minor: B builds two days of its first four, then fails. Those two are spent: the replan has 2 left,
    not 4, so the pass builds 2 target days in all and finishes none (before, tk got the full
    budget and finished: targets_finished == 1)."""
    settings = _settings(rollup_lookback_days=0, rollup_max_target_days=4)
    r = await _failing_identity_pass(eng, monkeypatch, settings, fail_from=date(2026, 12, 7))
    assert len(r.failures) == 1
    # B's 2 built days are spent and the replan (2 left) does not split tk (4 days): it waits for next pass
    assert (r.target_days_built, r.targets_finished) == (2, 0)


async def test_a_target_failing_late_keeps_its_progress_and_the_others_get_their_budget(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P7-1: B (5 days, the 5th..9th, budget 4) builds the 5th..7th and fails on the 8th, the last day of its
    budget, every time. Pass 1 charges the 3 days, claims B's rows and queues one continuation from the 8th. Pass 2
    plans tk first (B's continuation joined the back of the line) and gives it its whole budget of 4 days;
    B (the 8th on) fails at once, charging none.
    Before, B was unclaimed with no continuation, so every pass rebuilt the 5th..7th and tk got 1 day."""
    from cem.summary import rollup

    settings = _settings(rollup_lookback_days=0, rollup_max_target_days=4)
    r1 = await _failing_identity_pass(eng, monkeypatch, settings, fail_from=date(2026, 12, 8))
    assert len(r1.failures) == 1 and r1.target_days_built == 3
    waiting = [q for q in await _queue_state(eng) if not q[4]]
    assert [(q[1], q[2], q[3]) for q in waiting if q[1] == "ACC-B"] == [
        ("ACC-B", "2026-12-08", "rollup_cap_continuation")
    ]
    results, _failed = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    (r2,) = results
    assert (r2.target_days_built, r2.targets_finished) == (
        4,
        1,
    )  # tk ran in full, B's early days not rebuilt
    waiting2 = [(q[1], q[2]) for q in await _queue_state(eng) if not q[4]]
    assert ("ACC-B", "2026-12-08") in waiting2 and not any(w[0] == "ACC-tk" for w in waiting2)


async def test_a_lost_connection_still_aborts_the_table(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    import psycopg
    from sqlalchemy.exc import OperationalError

    from cem.summary import rollup

    settings = _settings(rollup_lookback_days=0)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B1'")
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'")
    calls: list[int | None] = []

    async def gone(conn: Any, spec: Any, day: date, identity_id: int | None) -> int:
        calls.append(identity_id)
        raise OperationalError("stmt", {}, psycopg.OperationalError("server closed the connection"))

    monkeypatch.setattr(rollup, "_build_target_day", gone)
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: None)
    results, failed = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert results == [] and [n for n, _ in failed] == ["ticket_daily"]
    assert len(calls) == 1  # the other target never ran


# ---- migration b0003's ticket trigger: a status-only change is queued from the day it can first alter ----

_STATUS_CASES = [
    # (id, status, closed_at, the UPDATE, the day it is queued from: "opened", "today" or a given day)
    (
        "A",
        "closed",
        None,
        "closed_at = '2026-12-08 10:00+00'",
        "opened",
    ),  # non-open, gets an end time
    (
        "B",
        "closed",
        "2026-12-07 12:00+00",
        "closed_at = NULL",
        "opened",
    ),  # its only time is cleared
    (
        "F",
        "in_progress",
        "2026-12-08 12:00+00",
        "norm_status = 'closed', closed_at = NULL",
        "opened",
    ),
    (
        "plain",
        "in_progress",
        None,
        "norm_status = 'closed'",
        "opened",
    ),  # closed with no time at all
    ("reopen", "closed", None, "norm_status = 'in_progress'", "opened"),
    ("churn_raw", "in_progress", None, "source_status = 'Waiting on vendor'", "today"),
    ("churn_open", "new", None, "norm_status = 'in_progress'", "today"),  # open to open
    ("timed", "closed", "2026-12-07 12:00+00", "closed_at = '2026-12-06 12:00+00'", "2026-12-06"),
]


@pytest.mark.parametrize(
    ("case", "status", "closed_at", "change", "expected"),
    _STATUS_CASES,
    ids=[c[0] for c in _STATUS_CASES],
)
async def test_a_status_only_change_is_queued_from_the_opened_day_only_when_the_backlog_can_change(
    eng: AsyncEngine, case: str, status: str, closed_at: str | None, change: str, expected: str
) -> None:
    """R5-2: the backlog counts a ticket on the days before its first end time only while it is open or has a
    resolved/closed time. A status-only change that flips that is queued from the opened day (the 5th) and the
    incremental rebuild equals one from scratch; one that does not (a raw status, open to open) is queued from today, with no churn of the old days, and a
    time moved while the ticket stays counted from the earlier of the two."""
    settings = _settings(rollup_lookback_days=0)
    closed = "NULL" if closed_at is None else f"'{closed_at}'"
    await _sql(
        eng,
        "INSERT INTO core.source_identity (source_system_id, source_key) "
        "SELECT source_system_id, 'ACC-R5' FROM core.source_system WHERE code = 'tk'",
    )
    await _sql(
        eng,
        "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, "  # noqa: S608
        "norm_severity, norm_status, closed_at) "
        "SELECT s.source_system_id, 'R5-T', i.source_identity_id, '2026-12-05 10:00+00', 'task', 'low', "
        f"'{status}', {closed} FROM core.source_system s JOIN core.source_identity i USING (source_system_id) "
        "WHERE s.code = 'tk' AND i.source_key = 'ACC-R5'",
    )
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)

    await _sql(eng, f"UPDATE core.ticket SET {change} WHERE source_key = 'R5-T'")  # noqa: S608
    queued = await _rows(
        eng,
        "SELECT q.from_day::text, core.utc_today()::text FROM summary.rebuild_queue q "
        "JOIN core.source_identity i USING (source_identity_id) "
        "WHERE q.processed_at IS NULL AND i.source_key = 'ACC-R5'",
    )
    assert len(queued) == 1
    from_day, today_utc = queued[0]
    assert from_day == {"opened": "2026-12-05", "today": today_utc}.get(expected, expected), case

    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    incremental = await _rows(eng, _TICKETS_ALL)
    await _sql(eng, "DELETE FROM summary.ticket_daily")
    await _sql(eng, "DELETE FROM summary.day_state WHERE summary_table = 'ticket_daily'")
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert await _rows(eng, _TICKETS_ALL) == incremental, case


async def test_a_target_failing_its_first_day_does_not_starve_an_oversized_one_behind_it(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R8-1: B (the oldest row) fails its first day every pass and builds nothing, so the whole budget of 3 is
    still there for the replan: tk (4 days, larger than the budget) is split each pass, its continuation moves
    on, and its early days are not rebuilt. Before, the replan never split an oversized target, so the pass
    built nothing and every pass was the same."""
    from cem.summary import rollup

    settings = _settings(rollup_lookback_days=0, rollup_max_target_days=3)
    r1 = await _failing_identity_pass(eng, monkeypatch, settings, fail_from=date(2026, 12, 1))
    assert len(r1.failures) == 1
    assert r1.target_days_built == 3  # tk's 6th..8th
    waiting = [(q[1], q[2], q[3]) for q in await _queue_state(eng) if not q[4]]
    assert ("ACC-tk", "2026-12-09", "rollup_cap_continuation") in waiting
    assert r1.continuation is not None and r1.continuation[1] == date(2026, 12, 9)

    results, _failed = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    (r2,) = results
    assert r2.target_days_built >= 1  # tk resumes at the 9th: not the 6th..8th again
    waiting2 = [(q[1], q[2]) for q in await _queue_state(eng) if not q[4]]
    assert not any(w[0] == "ACC-tk" and w[1] < "2026-12-09" for w in waiting2)


async def test_a_kept_progress_pass_counts_as_progress(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R8-1 minor: B builds 3 days and fails; its kept continuation is reported as the table's, so the pass
    moves the line (a first continuation where there was none counts) for the loop's pause."""
    from cem.summary.rollup import _targets_progressed, _TargetState

    settings = _settings(rollup_lookback_days=0, rollup_max_target_days=4)
    r = await _failing_identity_pass(eng, monkeypatch, settings, fail_from=date(2026, 12, 8))
    assert r.continuation is not None and r.continuation[1] == date(2026, 12, 8)
    assert _targets_progressed(_TargetState(r.targets_left, r.queue_head, None), r)


def _failing_days(
    monkeypatch: pytest.MonkeyPatch, bad: set[date], exc: Exception | None = None
) -> list[date]:
    """Make ``_build_day`` raise for the days in ``bad`` (a ValueError unless ``exc``); returns the days tried."""
    from cem.summary import rollup

    real = rollup._build_day
    tried: list[date] = []

    async def flaky(conn: Any, spec: Any, day: date) -> int:
        tried.append(day)
        if day in bad:
            raise exc or ValueError("boom")
        return await real(conn, spec, day)

    monkeypatch.setattr(rollup, "_build_day", flaky)
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: None)
    return tried


async def _states(eng: AsyncEngine, table: str = "ticket_daily") -> dict[str, str]:
    rows = await _rows(
        eng,
        f"SELECT day::text, status FROM summary.day_state WHERE summary_table = '{table}' ORDER BY day",  # noqa: S608
    )
    return {r[0]: r[1] for r in rows}  # type: ignore[misc]


async def _waiting(eng: AsyncEngine, table: str = "ticket_daily") -> list[str]:
    """Days whose last build failed: ``building`` (never built) or complete with no ``completed_at``."""
    rows = await _rows(
        eng,
        f"SELECT day::text FROM summary.day_state WHERE summary_table = '{table}' "  # noqa: S608
        "AND (status = 'building' OR completed_at IS NULL) ORDER BY day",
    )
    return [r[0] for r in rows]  # type: ignore[misc]


async def test_a_failing_old_full_day_does_not_block_yesterday_or_the_targets(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E11-1, P12-1: a complete full day that fails keeps serving its earlier build (still complete for Cube) and
    waits for a retry; everything else goes on as if it were built: both ``*_all_day`` rows are claimed (the old
    one too), the identity target builds the other complete days (not the failed one), and the next pass
    rebuilds it."""
    from cem.summary import rollup
    from cem.summary.rollup import RollupFailedError

    settings = _settings(rollup_lookback_days=1)
    await _seed_second_identity(eng)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B1'")
    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES "
        "('ticket_all_day', '2026-12-05', 'old'), ('ticket_all_day', '2026-12-08', 'recent')",
    )

    real = rollup._build_day
    events: list[tuple[str, dict[str, Any]]] = []
    _failing_days(monkeypatch, {date(2026, 12, 5)})
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: events.append((event, kw)))
    with pytest.raises(RollupFailedError) as info:
        await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert info.value.tables == ["ticket_daily"]
    failed = [kw for event, kw in events if event == "rollup_day_failed"]
    assert [(k["table"], k["day"], k["error_type"]) for k in failed] == [
        ("ticket_daily", "2026-12-05", "ValueError")
    ]
    state = await _queue_state(eng)
    by_reason = {q[3]: q[4] for q in state if q[3] in ("old", "recent")}
    assert by_reason == {
        "old": True,
        "recent": True,
    }  # both claimed: the failed day waits for a retry in day_state
    assert (await _states(eng))["2026-12-05"] == "complete"  # Cube keeps its earlier build
    assert await _waiting(eng) == ["2026-12-05"]
    assert all(q[4] for q in state if q[1] == "ACC-B")  # the identity target ran
    low = await _rows(
        eng,
        "SELECT count(*) FROM summary.ticket_daily d JOIN core.source_identity i USING (source_identity_id) "
        "WHERE i.source_key = 'ACC-B' AND d.norm_severity = 'low' AND d.norm_class = 'incident'",
    )
    assert (
        low[0][0] == 4
    )  # the 6th .. the 9th: the failed 5th waits for a full rebuild, not a target day
    monkeypatch.setattr(rollup, "_build_day", real)  # fixed: the retry rebuilds the 5th
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert all(q[4] for q in await _queue_state(eng))
    assert await _waiting(eng) == [] and "2026-12-05" in await _days(eng, "ticket_daily")
    low = await _rows(
        eng,
        "SELECT count(*) FROM summary.ticket_daily d JOIN core.source_identity i USING (source_identity_id) "
        "WHERE i.source_key = 'ACC-B' AND d.norm_severity = 'low' AND d.norm_class = 'incident'",
    )
    assert low[0][0] == 5


async def test_a_first_build_day_that_fails_is_retried_as_a_gap_not_lost(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E11-1(a): the earliest day of a first build fails. It is recorded as building, so the next pass still
    starts from it (min(day_state)) and builds it as a gap; before, it left the range for good."""
    settings = _settings(rollup_lookback_days=0)
    from cem.summary import rollup

    real = rollup._build_day
    _failing_days(monkeypatch, {date(2026, 12, 4)})
    (r1,) = (await rollup._run_pass(eng, settings, "ticket_daily", TODAY))[0]
    assert len(r1.failures) == 1
    states = await _states(eng)
    assert states["2026-12-04"] == "building" and len(states) == 6
    monkeypatch.setattr(rollup, "_build_day", real)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert await _days(eng, "ticket_daily") == [f"2026-12-0{n}" for n in range(4, 10)]
    assert await _rows(eng, _TICKETS) == EXPECTED_TICKETS


async def test_a_capped_span_with_a_failing_oldest_day_builds_the_days_after_the_cut(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E11-1(b): cap 3, an ``all_day`` row from the 5th, the 5th always fails. The row is claimed and the
    continuation (from the first cut day) carries on, so the 7th and 8th are built on the next pass instead of
    the same three days being rebuilt every pass; the failed 5th waits and is tried last."""
    settings = _settings(rollup_lookback_days=1, rollup_max_days=3)
    await rollup_pass(eng, _settings(rollup_lookback_days=0), only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES "
        "('ticket_all_day', '2026-12-05', 'old')",
    )
    await _sql(
        eng, "UPDATE summary.ticket_daily SET opened_count = 99 WHERE activity_date > '2026-12-06'"
    )
    tried = _failing_days(monkeypatch, {date(2026, 12, 5)})
    from cem.summary import rollup

    seen: list[set[date]] = []
    for _ in range(3):
        tried.clear()
        await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
        seen.append(set(tried))
    assert seen[0] == {date(2026, 12, 5), date(2026, 12, 6), date(2026, 12, 9)}
    assert seen[1] == {date(2026, 12, 7), date(2026, 12, 8), date(2026, 12, 9)}  # the continuation
    assert seen[2] == {date(2026, 12, 5), date(2026, 12, 9)}  # the waiting 5th takes the spare room
    assert all(q[4] for q in await _queue_state(eng))
    wrong = await _rows(eng, "SELECT count(*) FROM summary.ticket_daily WHERE opened_count = 99")
    assert wrong[0][0] == 0  # every day after the 6th was rebuilt
    assert await _waiting(eng) == ["2026-12-05"]


async def test_a_null_from_day_row_with_a_failing_day_is_claimed_and_not_repeated(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E11-1(b): a whole-history row (NULL ``from_day``) used to stay unclaimed while any day failed, so every
    pass rebuilt the whole history. Now it is claimed; the next pass retries only the failed gap."""
    settings = _settings(rollup_lookback_days=0)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES "
        "('ticket_all_day', NULL, 'everything')",
    )
    tried = _failing_days(monkeypatch, {date(2026, 12, 5)})
    from cem.summary import rollup

    (r1,) = (await rollup._run_pass(eng, settings, "ticket_daily", TODAY))[0]
    assert r1.days_built == 5 and r1.queue_claimed == 1
    assert all(q[4] for q in await _queue_state(eng))
    tried.clear()
    (r2,) = (await rollup._run_pass(eng, settings, "ticket_daily", TODAY))[0]
    assert tried == [date(2026, 12, 5)] and r2.days_built == 0  # only the gap


async def test_a_failed_promoted_day_still_advances_the_targets_and_is_not_promoted_again(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E11-1(c)(d): as the crossover test, but the promoted 5th fails. The targets advance as usual (rows
    claimed, continuations from the 7th), no replan; the 5th waits for a retry (still complete for Cube) that
    the next pass builds once, not promoted a second time; the failure counts under ``day_failures``."""
    settings = _settings(
        rollup_lookback_days=0,
        rollup_max_days=2,
        rollup_max_target_days=3,
        rollup_target_crossover=2,
    )
    await _seed_second_identity(eng)
    for stmt in _THIRD_IDENTITY.split(";\n"):
        await _sql(eng, stmt)
    await rollup_pass(eng, _settings(rollup_lookback_days=0), only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    for key in ("B1", "C-1", "T2"):
        await _sql(eng, f"UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = '{key}'")  # noqa: S608
    tried = _failing_days(monkeypatch, {date(2026, 12, 5)})
    from cem.summary import rollup

    results, failed = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    (r1,) = results
    assert [n for n, _ in failed] == ["ticket_daily"] and len(r1.failures) == 1
    assert (r1.crossover_days, r1.targets_advanced, r1.targets_finished) == (1, 2, 1)
    assert (r1.target_days_built, r1.targets_left, r1.queue_claimed) == (3, 2, 3)
    assert tried == [date(2026, 12, 5), date(2026, 12, 6)]
    assert [(q[1], q[2], q[4]) for q in await _queue_state(eng) if q[3].startswith("rollup_")] == [
        ("ACC-C", "2026-12-07", False),
        ("ACC-tk", "2026-12-07", False),
    ]
    assert await _waiting(eng) == ["2026-12-05"]
    assert (await _states(eng))["2026-12-05"] == "complete"  # waiting, still counted by Cube
    tried.clear()
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried.count(date(2026, 12, 5)) == 1  # the waiting tier, not a promotion on top of it


_B0 = """
INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, norm_class, norm_severity,
                         norm_status)
SELECT s.source_system_id, 'B0', i.source_identity_id, '2026-12-04 09:00+00', 'incident', 'high', 'new'
FROM core.source_system s JOIN core.source_identity i USING (source_system_id)
WHERE s.code = 'tk' AND i.source_key = 'ACC-B'
"""


def _claimed(state: list[tuple[object, ...]], key: str) -> bool:
    """Whether every queue row of identity ``key`` (or of reason ``key``) is processed."""
    rows = [q for q in state if q[1] == key or q[3] == key]
    assert rows, key
    return all(bool(q[4]) for q in rows)


@pytest.mark.parametrize(
    ("bad", "tried_first", "waiting_first"),
    [
        # failing in a row in build order: the 5th and 6th are not tried, and wait
        ({7, 8}, [9, 8, 7], [5, 6, 7, 8]),
        # adjacent old days: both tried (the last two of the order), nothing left untried
        ({5, 6}, [9, 8, 7, 6, 5], [5, 6]),
    ],
)
async def test_two_days_that_always_fail_never_block_yesterday_the_claims_or_the_targets(
    eng: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    bad: set[int],
    tried_first: list[int],
    waiting_first: list[int],
) -> None:
    """P12-1, round 14: two days that fail every time. Pass 1 builds yesterday first, claims the ``*_all_day``
    row and the identity target's row and runs the target (nothing is held); the failing days and the days
    the stop left untried wait, complete for Cube with their earlier build. Later passes try the waiting
    days last (rotated), each once, until the cause is fixed."""
    from cem.summary import rollup

    bad_days = {date(2026, 12, n) for n in bad}
    settings = _settings(rollup_lookback_days=1)
    monkeypatch.setitem(rollup._turns, "ticket_daily", 0)  # a fixed rotation
    await _seed_second_identity(eng)
    await _sql(eng, _B0)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B0'")
    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES "
        "('ticket_all_day', '2026-12-05', 'old')",
    )
    await _sql(
        eng, "UPDATE summary.ticket_daily SET opened_count = 99 WHERE activity_date = '2026-12-09'"
    )
    real = rollup._build_day
    tried = _failing_days(monkeypatch, bad_days)

    (r1,), _ = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried == [date(2026, 12, n) for n in tried_first]  # yesterday first, then newest first
    sentinel = await _rows(eng, "SELECT count(*) FROM summary.ticket_daily WHERE opened_count = 99")
    assert sentinel[0][0] == 0 and "2026-12-09" in await _days(eng, "ticket_daily")
    state = await _queue_state(eng)
    assert _claimed(state, "old") and _claimed(state, "ACC-B")  # claimed in pass 1
    assert (
        r1.target_days_built == 1 and not r1.stopped
    )  # the 4th, B's only day outside the full plan
    assert await _waiting(eng) == [f"2026-12-0{n}" for n in waiting_first]
    assert all(
        v == "complete" for v in (await _states(eng)).values()
    )  # Cube keeps the earlier builds

    tried.clear()
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried[0] == date(2026, 12, 9) and len(tried) == len(set(tried))
    assert set(tried[1:]) <= {
        date(2026, 12, n) for n in waiting_first
    }  # the waiting days only, last
    assert all(v == "complete" for v in (await _states(eng)).values())

    monkeypatch.setattr(rollup, "_build_day", real)
    await rollup_pass(eng, settings, only="ticket_daily", today=TODAY)
    assert await _waiting(eng) == [] and len(await _days(eng, "ticket_daily")) == 6


async def test_a_first_build_with_two_failing_days_keeps_its_range_and_builds_the_rest_next_pass(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P12-1, round 14: first build, the 8th and 7th fail in a row after yesterday. The 4th..6th are not tried and
    wait as ``building`` rows (the start stays the 4th); the next pass builds what the rotation reaches, the
    failing days stay inside the range and are tried with the other waiting days, last."""
    from cem.summary import rollup

    monkeypatch.setitem(rollup._turns, "ticket_daily", 0)
    settings = _settings(rollup_lookback_days=1)
    bad = {date(2026, 12, 7), date(2026, 12, 8)}
    tried = _failing_days(monkeypatch, bad)
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried == [date(2026, 12, n) for n in (9, 8, 7)]
    assert await _days(eng, "ticket_daily") == ["2026-12-09"]
    assert await _waiting(eng) == [f"2026-12-0{n}" for n in range(4, 9)]
    assert (await _states(eng))["2026-12-04"] == "building"
    tried.clear()
    await rollup._run_pass(
        eng, settings, "ticket_daily", TODAY
    )  # turn 1: the waiting days from the 5th
    assert tried == [date(2026, 12, n) for n in (9, 5, 6, 7, 8)]
    assert await _days(eng, "ticket_daily") == ["2026-12-05", "2026-12-06", "2026-12-09"]
    assert await _waiting(eng) == ["2026-12-04", "2026-12-07", "2026-12-08"]


async def test_a_systemic_timeout_costs_two_statements_a_pass_and_takes_no_day_out_of_cube(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P12-1, round 14: every day times out for real (57014: a statement longer than CEM_ROLLUP_STATEMENT_TIMEOUT_MS).
    Each pass tries exactly two days and stops (the first pass is stopped: nothing built, the identity target
    does not run); no previously complete day leaves Cube however many passes run (status stays ``complete``,
    only ``completed_at`` goes). The ``*_all_day`` row is claimed by the first pass all the same, and the days
    it planned wait. Once the timeout is fixed one pass rebuilds everything and claims the rest."""
    from cem.summary import rollup

    await _seed_second_identity(eng)
    await rollup_pass(eng, _settings(), only="ticket_daily", today=TODAY)
    await _drain_queue(eng)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'B1'")
    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES "
        "('ticket_all_day', '2026-12-05', 'old')",
    )
    real = rollup._build_day
    tried: list[date] = []

    async def slow(conn: Any, spec: Any, day: date) -> int:
        tried.append(day)
        await conn.execute(text("SELECT pg_sleep(2)"))
        return await real(conn, spec, day)

    monkeypatch.setattr(rollup, "_build_day", slow)
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: None)
    tight = _settings(rollup_statement_timeout_ms=50)
    for n in range(5):
        tried.clear()
        (r,), failed = await rollup._run_pass(eng, tight, "ticket_daily", TODAY)
        assert len(tried) == 2 and len(r.failures) == 2 and failed
        if n == 0:
            assert r.stopped and r.target_days_built == 0 and r.queue_claimed == 1
            assert _claimed(await _queue_state(eng), "old")
            assert not _claimed(await _queue_state(eng), "ACC-B")  # the target did not run
        assert all(s == "complete" for s in (await _states(eng)).values())
        assert len(await _states(eng)) == 6  # 4th..9th: all still complete for Cube
    assert (
        len(await _waiting(eng)) == 5
    )  # the 5th..9th: the planned days, each marked waiting (completed_at NULL)
    null_at = await _rows(
        eng,
        "SELECT count(*) FROM summary.day_state WHERE summary_table = 'ticket_daily' "
        "AND status = 'complete' AND completed_at IS NULL",
    )
    assert null_at[0][0] == 5  # status untouched, only completed_at went
    monkeypatch.setattr(rollup, "_build_day", real)
    await rollup_pass(eng, _settings(), only="ticket_daily", today=TODAY)
    assert await _waiting(eng) == [] and len(await _days(eng, "ticket_daily")) == 6
    assert all(q[4] for q in await _queue_state(eng))


async def test_a_failed_build_marks_the_day_waiting_even_if_another_process_completed_it_meanwhile(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 14: another rollup process completes the day while this one's build of it fails (e.g. timed out on
    the day lock). The mark is unconditional (there is no ``seen`` guard): the day loses its ``completed_at``
    and waits (still ``complete`` for Cube, with the other process's rows), and the next pass rebuilds it:
    for a never-built day (the 4th, first build) or a complete one (the 9th, later pass)."""
    from cem.summary import rollup

    real = rollup._build_day

    def racing(days: set[date]) -> None:
        async def build(conn: Any, spec: Any, day: date) -> int:
            if day in days:
                async with transaction(eng, "other-rollup") as other:
                    await real(other, spec, day)
                raise ValueError("timed out waiting for the day lock")
            return await real(conn, spec, day)

        monkeypatch.setattr(rollup, "_build_day", build)

    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: None)
    settings = _settings(rollup_lookback_days=1)
    racing({date(2026, 12, 4)})
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert await _waiting(eng) == ["2026-12-04"]
    assert (await _states(eng))["2026-12-04"] == "complete"
    monkeypatch.setattr(rollup, "_build_day", real)
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert await _waiting(eng) == [] and len(await _days(eng, "ticket_daily")) == 6
    racing({date(2026, 12, 9)})
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert await _waiting(eng) == ["2026-12-09"]
    monkeypatch.setattr(rollup, "_build_day", real)
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert await _waiting(eng) == [] and len(await _days(eng, "ticket_daily")) == 6


async def test_a_resource_limit_skips_the_day_and_a_statement_timeout_is_tried_once(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    import psycopg
    from psycopg.errors import ConfigurationLimitExceeded
    from sqlalchemy.exc import OperationalError

    from cem.summary import rollup

    settings = _settings(rollup_lookback_days=0)
    limit = OperationalError("stmt", {}, ConfigurationLimitExceeded("temp file limit"))
    tried = _failing_days(monkeypatch, {date(2026, 12, 5)}, limit)
    (r,) = (await rollup._run_pass(eng, settings, "ticket_daily", TODAY))[0]
    assert r.days_built == 5 and len(r.failures) == 1  # skipped, not aborted
    assert (await _states(eng))["2026-12-05"] == "building"

    inner = psycopg.OperationalError("canceling statement due to statement timeout")
    inner.sqlstate = "57014"  # type: ignore[attr-defined]
    tried = _failing_days(monkeypatch, {date(2026, 12, 5)}, OperationalError("stmt", {}, inner))
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried == [date(2026, 12, 5)]  # not retried at the same timeout


# ---- round 14: the repros over several passes, and the two day_state statements ---------------------------


async def _build_all(eng: AsyncEngine, **kw: object) -> None:
    """Every day complete, the queue drained."""
    await rollup_pass(
        eng, _settings(rollup_lookback_days=0, **kw), only="ticket_daily", today=TODAY
    )
    await _drain_queue(eng)


async def _unclaimed(eng: AsyncEngine, scope: str) -> list[tuple[object, ...]]:
    return await _rows(
        eng,
        "SELECT from_day::text, reason FROM summary.rebuild_queue "  # noqa: S608
        f"WHERE scope = '{scope}' AND processed_at IS NULL ORDER BY rebuild_id",
    )


async def test_a_old_waiting_days_that_always_fail_do_not_starve_the_newer_gaps(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """perf13: cap - lookback old days wait and always fail, and the 7th and 8th are never-built gaps. The gaps
    (and yesterday) are built in pass 1; the waiting days take the room that is left, rotated, last."""
    from cem.summary import rollup

    monkeypatch.setitem(rollup._turns, "ticket_daily", 0)
    await _build_all(eng)
    await _sql(
        eng,
        "UPDATE summary.day_state SET completed_at = NULL WHERE summary_table = 'ticket_daily' "
        "AND day IN ('2026-12-04', '2026-12-05')",
    )
    await _sql(
        eng,
        "DELETE FROM summary.day_state WHERE summary_table = 'ticket_daily' "
        "AND day IN ('2026-12-07', '2026-12-08')",
    )
    settings = _settings(
        rollup_lookback_days=1, rollup_max_days=3
    )  # cap - lookback = 2 waiting days
    bad = {date(2026, 12, 4), date(2026, 12, 5)}
    tried = _failing_days(monkeypatch, bad)
    (r1,), _ = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried == [date(2026, 12, n) for n in (9, 8, 7)]  # the cap is spent on the fresh days
    assert {"2026-12-07", "2026-12-08", "2026-12-09"} <= set(await _days(eng, "ticket_daily"))
    assert r1.waiting_left == 2 and r1.capped and r1.first_cut is None
    tried.clear()
    (r2,), _ = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried[0] == date(2026, 12, 9) and set(tried[1:]) == bad and r2.waiting_left == 0
    assert await _waiting(eng) == ["2026-12-04", "2026-12-05"]


async def test_b_a_block_of_failing_fresh_days_still_claims_the_queue_queues_the_continuation_and_runs_targets(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Seven adjacent always-failing fresh days (the 24th..30th November) inside a capped plan. Yesterday is
    built first, the second failure ends the day builds, and the pass still claims the ``*_all_day`` row,
    queues the cap continuation from the first day left out and runs the identity target."""
    from cem.summary import rollup

    monkeypatch.setitem(rollup._turns, "ticket_daily", 0)
    start = date(2026, 11, 20)
    await _build_all(eng, rollup_start_date=start)
    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES "
        "('ticket_all_day', '2026-11-22', 'old')",
    )
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'")
    settings = _settings(rollup_lookback_days=0, rollup_max_days=10, rollup_start_date=start)
    bad = {date(2026, 11, n) for n in range(24, 31)}
    tried = _failing_days(monkeypatch, bad)
    (r1,), _ = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried == [date(2026, 12, 9), date(2026, 11, 30), date(2026, 11, 29)]
    assert not r1.stopped and r1.target_days_built == 3  # T2's identity: the 6th..8th
    assert r1.first_cut == date(2026, 12, 1) and r1.queue_claimed >= 1
    assert await _unclaimed(eng, "ticket_all_day") == [("2026-12-01", "rollup_cap_continuation")]
    assert await _waiting(eng) == [
        f"2026-11-{n}" for n in range(22, 31)
    ]  # the failed and the untried
    assert all(q[4] for q in await _queue_state(eng) if q[1] == "ACC-tk")
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert await _unclaimed(eng, "ticket_all_day") == []  # the continuation is claimed next pass


async def test_c_two_failing_waiting_days_do_not_hold_back_an_identity_edit(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Lookback 0: nothing is fresh, the 4th and 5th wait and always fail. An identity edit made afterwards is
    built by the very next pass (the failing days never hold the targets), then the failing days are tried last."""
    from cem.summary import rollup

    await _build_all(eng)
    await _sql(
        eng,
        "UPDATE summary.day_state SET completed_at = NULL WHERE summary_table = 'ticket_daily' "
        "AND day IN ('2026-12-04', '2026-12-05')",
    )
    settings = _settings(rollup_lookback_days=0)
    tried = _failing_days(monkeypatch, {date(2026, 12, 4), date(2026, 12, 5)})
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    await _sql(eng, "UPDATE core.ticket SET norm_severity = 'low' WHERE source_key = 'T2'")
    tried.clear()
    (r,), _ = await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert r.target_days_built == 4 and set(tried) == {date(2026, 12, 4), date(2026, 12, 5)}
    assert all(q[4] for q in await _queue_state(eng))
    assert await _waiting(eng) == ["2026-12-04", "2026-12-05"]


async def test_d_two_failing_adjacent_old_days_still_complete_yesterday_and_claim_the_queue(
    eng: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A first build, the 5th and 6th always fail: pass 1 completes yesterday (and the 7th, 8th), claims the
    queue row, and leaves the 4th (untried), 5th and 6th waiting as building rows; nothing is lost."""
    from cem.summary import rollup

    await _sql(
        eng,
        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES "
        "('ticket_all_day', '2026-12-05', 'old')",
    )
    settings = _settings(rollup_lookback_days=0)
    bad = {date(2026, 12, 5), date(2026, 12, 6)}
    tried = _failing_days(monkeypatch, bad)
    await rollup._run_pass(eng, settings, "ticket_daily", TODAY)
    assert tried == [date(2026, 12, n) for n in (9, 8, 7, 6, 5)]
    assert await _days(eng, "ticket_daily") == ["2026-12-07", "2026-12-08", "2026-12-09"]
    assert await _waiting(eng) == ["2026-12-04", "2026-12-05", "2026-12-06"]
    assert await _unclaimed(eng, "ticket_all_day") == []
    assert (await _states(eng))["2026-12-04"] == "building"


async def test_g_ensure_rows_and_mark_waiting_write_what_the_design_says(eng: AsyncEngine) -> None:
    from cem.summary import rollup

    spec = rollup.TABLES["ticket_daily"]
    await _sql(
        eng,
        "INSERT INTO summary.day_state (summary_table, day, status, completed_at) VALUES "
        "('ticket_daily', '2026-12-04', 'complete', now()), "
        "('ticket_daily', '2026-12-05', 'building', NULL), "
        "('alert_daily', '2026-12-06', 'complete', now())",
    )

    async def snapshot() -> list[tuple[object, ...]]:
        return await _rows(
            eng,
            "SELECT summary_table, day::text, status, completed_at IS NULL "
            "FROM summary.day_state ORDER BY 1, 2",
        )

    d = date
    await rollup._ensure_rows(eng, spec, [])  # nothing to do
    await rollup._mark_waiting(eng, spec, [])
    assert len(await snapshot()) == 3
    # never-built days get building rows (duplicates fine); existing rows are left as they are
    await rollup._ensure_rows(
        eng, spec, [d(2026, 12, 4), d(2026, 12, 5), d(2026, 12, 6), d(2026, 12, 6)]
    )
    assert await snapshot() == [
        ("alert_daily", "2026-12-06", "complete", False),
        ("ticket_daily", "2026-12-04", "complete", False),
        ("ticket_daily", "2026-12-05", "building", True),
        ("ticket_daily", "2026-12-06", "building", True),
    ]
    # a waiting mark: completed_at NULL for a complete day (status untouched), a building row for a new day
    await rollup._mark_waiting(
        eng, spec, [d(2026, 12, 4), d(2026, 12, 5), d(2026, 12, 7), d(2026, 12, 7)]
    )
    assert await snapshot() == [
        ("alert_daily", "2026-12-06", "complete", False),  # another table: untouched
        ("ticket_daily", "2026-12-04", "complete", True),
        ("ticket_daily", "2026-12-05", "building", True),
        ("ticket_daily", "2026-12-06", "building", True),
        ("ticket_daily", "2026-12-07", "building", True),
    ]
