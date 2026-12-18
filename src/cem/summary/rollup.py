"""Daily rollups: fills ``summary.ticket_daily``, ``alert_daily`` and ``alert_step_daily``.

Plain SQL, one statement set per table. A day is built in one transaction: take the (table, day)
advisory lock, delete the day's rows, ``INSERT ... SELECT ... GROUP BY`` from the views that decide what
counts, mark the day ``complete`` in ``summary.day_state``. Readers see the old day or the new day,
never half of one. Day bounds are UTC ``timestamptz`` so the partitioned alert tables prune.

Which days: see :func:`select_days` (gaps, queued rebuilds, a short lookback; never today; capped).
The unprocessed queue rows of the table's own scopes are read first and exactly those ids are marked
processed after the days are built. A crash leaves them unprocessed and the next pass redoes the work.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from cem.config import Settings
from cem.db.transaction import transaction

log = structlog.get_logger(__name__)

ACTOR = "cem-rollup"


@dataclass(frozen=True, slots=True)
class DayPlan:
    days: list[date]  # oldest first, at most the cap
    first_cut: date | None  # the first wanted day the cap left out, else None


def select_days(
    *,
    start: date | None,
    today: date,
    complete: Collection[date],
    queue_from: Sequence[date | None],
    lookback: int,
    cap: int,
) -> DayPlan:
    """The days to build, oldest first, at most ``cap``, never ``today`` (UTC).

    Wanted: every day from ``start`` to yesterday that is not complete; every day from the earliest
    queued ``from_day`` (``None`` = ``start``) to yesterday; the last ``lookback`` days.
    """
    yesterday = today - timedelta(days=1)
    if start is None or start > yesterday:
        return DayPlan([], None)
    wanted: set[date] = set()
    n = (yesterday - start).days + 1
    done = set(complete)
    wanted.update(d for d in (start + timedelta(days=i) for i in range(n)) if d not in done)
    if queue_from:
        earliest = min(start if d is None else max(d, start) for d in queue_from)
        wanted.update(earliest + timedelta(days=i) for i in range((yesterday - earliest).days + 1))
    wanted.update(yesterday - timedelta(days=i) for i in range(min(lookback, n)))
    ordered = sorted(wanted)
    return DayPlan(ordered[:cap], ordered[cap] if len(ordered) > cap else None)


# ---- the SQL, one set per table ------------------------------------------------------------------

_TICKET_START = "SELECT (min(opened_at) AT TIME ZONE 'UTC')::date FROM core.ticket"
_ALERT_START = "SELECT (min(received_at) AT TIME ZONE 'UTC')::date FROM core.alert"

_TICKET_INSERT = """
INSERT INTO summary.ticket_daily
  (activity_date, source_system_id, source_identity_id, offering_id, norm_class, norm_severity,
   opened_count, top_level_opened_count, resolved_count, closed_count, open_backlog_count,
   sum_ack_seconds, sum_first_response_seconds, sum_resolve_seconds, sum_time_worked_seconds,
   audit_mode_opened_count)
SELECT CAST(:day AS date), source_system_id, source_identity_id, offering_id, norm_class, norm_severity,
       opened, top_opened, resolved, closed, backlog, ack_s, first_s, resolve_s, worked_s, audit_opened
FROM (
  SELECT source_system_id, source_identity_id, offering_id, norm_class, norm_severity,
         sum(opened)::int AS opened, sum(top_opened)::int AS top_opened, sum(resolved)::int AS resolved,
         sum(closed)::int AS closed, sum(backlog)::int AS backlog, sum(ack_s)::bigint AS ack_s,
         sum(first_s)::bigint AS first_s, sum(resolve_s)::bigint AS resolve_s,
         sum(worked_s)::bigint AS worked_s, sum(audit_opened)::int AS audit_opened
  FROM (
    SELECT e.source_system_id, e.source_identity_id, e.offering_id, e.norm_class, e.norm_severity,
           (e.effective_opened_at >= :d0 AND e.effective_opened_at < :d1)::int AS opened,
           (e.is_top_level AND e.effective_opened_at >= :d0 AND e.effective_opened_at < :d1)::int AS top_opened,
           COALESCE(e.resolved_at >= :d0 AND e.resolved_at < :d1, false)::int AS resolved,
           COALESCE(e.closed_at >= :d0 AND e.closed_at < :d1, false)::int AS closed,
           (e.norm_status <> 'cancelled'
            AND NOT COALESCE(e.resolved_at < :d1, false)
            AND NOT COALESCE(e.closed_at < :d1, false))::int AS backlog,
           CASE WHEN e.acknowledged_at >= :d0 AND e.acknowledged_at < :d1
                THEN GREATEST(extract(epoch FROM e.acknowledged_at - e.effective_opened_at), 0)::bigint
                ELSE 0 END AS ack_s,
           CASE WHEN e.first_response_at >= :d0 AND e.first_response_at < :d1
                THEN GREATEST(extract(epoch FROM e.first_response_at - e.effective_opened_at), 0)::bigint
                ELSE 0 END AS first_s,
           CASE WHEN e.resolved_at >= :d0 AND e.resolved_at < :d1
                THEN GREATEST(extract(epoch FROM e.resolved_at - e.effective_opened_at), 0)::bigint
                ELSE 0 END AS resolve_s,
           CASE WHEN e.resolved_at >= :d0 AND e.resolved_at < :d1
                THEN COALESCE(e.chain_time_worked_seconds, 0) ELSE 0 END AS worked_s,
           0 AS audit_opened
    FROM core.v_ticket_effective e
    WHERE e.effective_opened_at < :d1
    UNION ALL
    SELECT t.source_system_id, t.source_identity_id, t.offering_id, t.norm_class, t.norm_severity,
           0, 0, 0, 0, 0, 0, 0, 0, 0, 1
    FROM core.v_ticket_audit_mode a
    JOIN core.ticket t ON t.ticket_id = a.ticket_id
    WHERE a.opened_at >= :d0 AND a.opened_at < :d1
  ) x
  GROUP BY source_system_id, source_identity_id, offering_id, norm_class, norm_severity
) g
WHERE opened <> 0 OR top_opened <> 0 OR resolved <> 0 OR closed <> 0 OR backlog <> 0 OR ack_s <> 0
   OR first_s <> 0 OR resolve_s <> 0 OR worked_s <> 0 OR audit_opened <> 0
"""

_ALERT_INSERT = """
INSERT INTO summary.alert_daily
  (activity_date, source_system_id, source_identity_id, offering_id, norm_severity, received_count,
   routed_to_customer_count, excluded_by_rule_count, closed_by_automation_count,
   handed_to_person_count, pending_count, sum_to_disposition_ms)
SELECT CAST(:day AS date), a.source_system_id, a.source_identity_id, a.offering_id, a.norm_severity,
       count(*)::int,
       count(*) FILTER (WHERE a.disposition = 'routed_to_customer')::int,
       count(*) FILTER (WHERE a.disposition = 'excluded_by_rule')::int,
       count(*) FILTER (WHERE a.disposition = 'closed_by_automation')::int,
       count(*) FILTER (WHERE a.disposition = 'handed_to_person')::int,
       count(*) FILTER (WHERE a.disposition = 'pending')::int,
       COALESCE(sum(GREATEST(extract(epoch FROM a.disposition_at - a.received_at) * 1000, 0))
                FILTER (WHERE a.disposition_at IS NOT NULL), 0)::bigint
FROM core.v_alert_effective a
WHERE a.received_at >= :d0 AND a.received_at < :d1
GROUP BY a.source_system_id, a.source_identity_id, a.offering_id, a.norm_severity
"""

_STEP_INSERT = """
INSERT INTO summary.alert_step_daily
  (activity_date, source_system_id, step_kind, automation_job_id, automation_rule_id, outcome,
   step_count, sum_duration_ms, max_duration_ms)
SELECT CAST(:day AS date), a.source_system_id, s.step_kind, s.automation_job_id, s.automation_rule_id,
       s.outcome, count(*),
       COALESCE(sum(extract(epoch FROM s.ended_at - s.started_at) * 1000), 0)::bigint,
       COALESCE(max(extract(epoch FROM s.ended_at - s.started_at) * 1000), 0)::bigint
FROM core.alert_step s
JOIN core.alert a ON a.alert_id = s.alert_id AND a.received_at = s.alert_received_at
WHERE s.alert_received_at >= :d0 AND s.alert_received_at < :d1
  AND a.received_at >= :d0 AND a.received_at < :d1
GROUP BY a.source_system_id, s.step_kind, s.automation_job_id, s.automation_rule_id, s.outcome
"""


@dataclass(frozen=True, slots=True)
class RollupTable:
    name: str
    start_sql: str
    delete_sql: str
    insert_sql: str
    scopes: tuple[str, ...]  # queue scopes this table answers to
    all_day_scope: str | None  # the scope a cap continuation row is written with


TABLES: dict[str, RollupTable] = {
    t.name: t
    for t in (
        RollupTable(
            "ticket_daily",
            _TICKET_START,
            "DELETE FROM summary.ticket_daily WHERE activity_date = :day",
            _TICKET_INSERT,
            ("ticket_day", "ticket_noid_day", "ticket_all_day"),
            "ticket_all_day",
        ),
        RollupTable(
            "alert_daily",
            _ALERT_START,
            "DELETE FROM summary.alert_daily WHERE activity_date = :day",
            _ALERT_INSERT,
            ("alert_day", "alert_noid_day", "alert_all_day"),
            "alert_all_day",
        ),
        RollupTable(
            "alert_step_daily",
            _ALERT_START,
            "DELETE FROM summary.alert_step_daily WHERE activity_date = :day",
            _STEP_INSERT,
            (),
            None,
        ),
    )
}


@dataclass(frozen=True, slots=True)
class TableResult:
    table: str
    days_built: int
    rows_written: int
    queue_claimed: int
    duration_ms: int


async def _read_queue(
    engine: AsyncEngine, spec: RollupTable
) -> tuple[list[int], list[date | None]]:
    if not spec.scopes:
        return [], []
    async with transaction(engine, ACTOR) as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT rebuild_id, from_day FROM summary.rebuild_queue "
                    "WHERE processed_at IS NULL AND scope = ANY(CAST(:scopes AS text[])) "
                    "ORDER BY rebuild_id"
                ),
                {"scopes": list(spec.scopes)},
            )
        ).all()
    return [r[0] for r in rows], [r[1] for r in rows]


async def _build_day(conn: AsyncConnection, spec: RollupTable, day: date) -> int:
    d0 = datetime(day.year, day.month, day.day, tzinfo=UTC)
    params = {"day": day, "d0": d0, "d1": d0 + timedelta(days=1)}
    await conn.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
        {"k": f"rollup:{spec.name}:{day.isoformat()}"},
    )
    await conn.execute(text(spec.delete_sql), {"day": day})
    written = (await conn.execute(text(spec.insert_sql), params)).rowcount
    await conn.execute(
        text(
            "INSERT INTO summary.day_state (summary_table, day, status, completed_at) "
            "VALUES (:t, :day, 'complete', now()) "
            "ON CONFLICT (summary_table, day) DO UPDATE "
            "SET status = 'complete', completed_at = now()"
        ),
        {"t": spec.name, "day": day},
    )
    return written


async def rollup_table(
    engine: AsyncEngine, settings: Settings, spec: RollupTable, today: date
) -> TableResult:
    started = time.monotonic()
    ids, queue_from = await _read_queue(engine, spec)
    async with transaction(engine, ACTOR) as conn:
        start = settings.rollup_start_date or (await conn.execute(text(spec.start_sql))).scalar()
        complete = {
            r[0]
            for r in (
                await conn.execute(
                    text(
                        "SELECT day FROM summary.day_state "
                        "WHERE summary_table = :t AND status = 'complete'"
                    ),
                    {"t": spec.name},
                )
            ).all()
        }
    plan = select_days(
        start=start,
        today=today,
        complete=complete,
        queue_from=queue_from,
        lookback=settings.rollup_lookback_days,
        cap=settings.rollup_max_days,
    )
    rows = 0
    for day in plan.days:
        async with transaction(engine, ACTOR) as conn:
            rows += await _build_day(conn, spec, day)
    if ids or (plan.first_cut is not None and spec.all_day_scope):
        async with transaction(engine, ACTOR) as conn:
            if ids:
                await conn.execute(
                    text(
                        "UPDATE summary.rebuild_queue SET processed_at = now() "
                        "WHERE rebuild_id = ANY(CAST(:ids AS bigint[])) AND processed_at IS NULL"
                    ),
                    {"ids": ids},
                )
            if plan.first_cut is not None and spec.all_day_scope:
                await conn.execute(
                    text(
                        "INSERT INTO summary.rebuild_queue (scope, from_day, reason) "
                        "VALUES (:scope, :d, 'rollup_cap_continuation')"
                    ),
                    {"scope": spec.all_day_scope, "d": plan.first_cut},
                )
    result = TableResult(
        spec.name,
        len(plan.days),
        rows,
        len(ids),
        round((time.monotonic() - started) * 1000),
    )
    log.info(
        "rollup_table",
        table=result.table,
        days_built=result.days_built,
        rows_written=result.rows_written,
        queue_claimed=result.queue_claimed,
        capped=plan.first_cut is not None,
        duration_ms=result.duration_ms,
    )
    return result


async def rollup_pass(
    engine: AsyncEngine,
    settings: Settings,
    *,
    only: str | None = None,
    today: date | None = None,
) -> list[TableResult]:
    """One pass over the tables (or just ``only``), in a fixed order."""
    day = today or datetime.now(UTC).date()
    return [
        await rollup_table(engine, settings, spec, day)
        for spec in TABLES.values()
        if only is None or spec.name == only
    ]


async def rollup_loop(
    engine: AsyncEngine, settings: Settings, stop: asyncio.Event, *, only: str | None = None
) -> None:
    """Repeat the pass every ``rollup_interval_s`` until ``stop`` is set."""
    log.info("rollup_started", interval_s=settings.rollup_interval_s)
    while not stop.is_set():
        await rollup_pass(engine, settings, only=only)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), settings.rollup_interval_s)
    log.info("rollup_stopped")
