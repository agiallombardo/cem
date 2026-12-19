"""Daily rollups: fills ``summary.ticket_daily``, ``alert_daily`` and ``alert_step_daily``.

Plain SQL, one statement set per table. A day is built in one transaction: take the (table, day)
advisory lock, delete the day's rows, ``INSERT ... SELECT ... GROUP BY`` from the views that decide what
counts, mark the day ``complete`` in ``summary.day_state``. Readers see the old day or the new day,
never half of one. Day bounds are UTC ``timestamptz`` so the partitioned alert tables prune.

Which days: see :func:`select_days` (gaps, ``*_all_day`` queue rows, a short lookback; never today;
capped). Queue rows that name one identity (or the records naming none) are rebuilt for that identity
only, oldest waiting first, see :func:`plan_targets` (a day many targets want is built in full). The
unprocessed queue rows of the table's own scopes are read first and exactly those ids are marked
processed once their work is built (or its days wait). A crash leaves them unprocessed and the next
pass redoes the work.

A day is *waiting* when its ``day_state`` row is not ``complete`` or has no ``completed_at``. A full
day that fails (or that a pass planned and did not reach) waits: a day with no row becomes ``building``,
a row loses its ``completed_at`` and keeps its status (Cube counts only ``complete`` rows, so a waiting
complete day keeps its earlier totals). A pass builds, in this order: the fresh days (not waiting)
newest first, the promoted days, the identity targets, the waiting days last. Before building, every
planned fresh day gets a row. Two failed day builds in a row end the day builds; two failed builds at
the start of a pass (nothing built) end the pass. Neither holds back the queue: the ``*_all_day`` rows
are claimed and the cap continuation queued on every pass.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Collection, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from itertools import islice

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from cem.config import Settings
from cem.db.errors import db_error_details, is_db_unavailable
from cem.db.transaction import transaction
from cem.logging import error_fields

log = structlog.get_logger(__name__)

ACTOR = "cem-rollup"


@dataclass(frozen=True, slots=True)
class DayPlan:
    days: list[date]  # the fresh (not waiting) days to build, oldest first, at most the cap
    first_cut: date | None  # the oldest fresh wanted day the cap left out, else None
    gaps_left: int = 0  # never-completed fresh days the cap left out
    retry: list[date] = field(default_factory=list)  # waiting days to build last, in rotated order
    waiting_left: int = 0  # waiting days the room left out


def select_days(
    *,
    start: date | None,
    today: date,
    complete: Collection[date],
    queue_from: Sequence[date | None],
    lookback: int,
    cap: int,
    retry: Collection[date] = (),
    turn: int = 0,
) -> DayPlan:
    """The days to build, never ``today`` (UTC): ``days`` (fresh, oldest first) and ``retry`` (waiting), in
    all at most ``cap``.

    ``retry`` are the waiting days (their last build failed or was never reached); those within
    ``start`` .. yesterday are the *waiting* days. Every other day is *fresh*. Fresh days wanted: every
    day from ``start`` to yesterday that is not complete; every day from the earliest queued ``from_day``
    (``None`` = ``start``) to yesterday; the last ``lookback`` days. When more are wanted than ``cap``,
    the lookback window (newest first, yesterday first of all) goes, then the days never completed, then
    the queue-driven rebuilds oldest first, so old queue rows cannot starve the newest days. The tiers are
    computed over the fresh days only (a waiting day is in none of them; yesterday joins the lookback
    tier only when it is a fresh gap or a queued day). ``first_cut`` is the oldest fresh day left out (a
    waiting day is never cut: its row keeps it wanted); a queue row from it covers every cut day.

    The waiting days are a last tier: they take only the room the fresh days leave (``cap`` minus the
    days kept). They are sorted by date and rotated by ``turn`` modulo their number (a pass-by-pass
    counter), so a few that always fail cannot keep the others from being tried for ever; the first ones
    of the rotated list go to ``retry`` and ``waiting_left`` counts the rest.
    """
    yesterday = today - timedelta(days=1)
    if start is None or start > yesterday:
        return DayPlan([], None)
    n = (yesterday - start).days + 1
    waiting = sorted(d for d in set(retry) if start <= d <= yesterday)
    wait_set = set(waiting)
    done = set(complete)
    gaps = {
        d
        for d in (start + timedelta(days=i) for i in range(n))
        if d not in done and d not in wait_set
    }
    queued: set[date] = set()
    if queue_from:
        earliest = min(start if d is None else max(d, start) for d in queue_from)
        queued.update(
            d
            for d in (earliest + timedelta(days=i) for i in range((yesterday - earliest).days + 1))
            if d not in wait_set
        )
    recent = {yesterday - timedelta(days=i) for i in range(min(lookback, n))} - wait_set
    if yesterday in gaps or yesterday in queued:
        recent.add(yesterday)
    chosen: list[date] = []
    seen: set[date] = set()
    for tier in (recent, gaps, queued):
        # the recent tier newest first: yesterday is built even when the cap is below the lookback
        for day in sorted(tier - seen, reverse=tier is recent):
            seen.add(day)
            chosen.append(day)
    kept = chosen[:cap]
    cut = chosen[cap:]
    gaps_left = len(gaps.intersection(cut))
    again: list[date] = []
    if waiting:
        k = turn % len(waiting)
        again = (waiting[k:] + waiting[:k])[: max(0, cap - len(kept))]
    return DayPlan(
        sorted(kept), min(cut) if cut else None, gaps_left, again, len(waiting) - len(again)
    )


# ---- the SQL, one set per table ------------------------------------------------------------------

# ``{ident_e}`` ``{ident_t}`` ``{ident_a}`` (aliases e, t, a) are replaced by :func:`render_insert`: nothing
# for a full day, or one identity's predicate for an identity rebuild. The text is generated (not an OR with
# a boolean parameter) so the planner can push the identity into the views and use the identity indexes.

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
           (NOT COALESCE(e.resolved_at < :d1, false)
            AND NOT COALESCE(e.closed_at < :d1, false)
            AND (e.is_open OR e.resolved_at IS NOT NULL OR e.closed_at IS NOT NULL))::int AS backlog,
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
    WHERE e.effective_opened_at < :d1 {ident_e}
    UNION ALL
    SELECT t.source_system_id, t.source_identity_id, t.offering_id, t.norm_class, t.norm_severity,
           0, 0, 0, 0, 0, 0, 0, 0, 0, 1
    FROM core.v_ticket_audit_mode a
    JOIN core.ticket t ON t.ticket_id = a.ticket_id
    WHERE a.opened_at >= :d0 AND a.opened_at < :d1 {ident_t}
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
WHERE a.received_at >= :d0 AND a.received_at < :d1 {ident_a}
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
    day_scope: str | None = None  # rows naming one identity: rebuild that identity's rows
    noid_scope: str | None = None  # rows naming no identity: rebuild the identity-less rows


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
            "ticket_day",
            "ticket_noid_day",
        ),
        RollupTable(
            "alert_daily",
            _ALERT_START,
            "DELETE FROM summary.alert_daily WHERE activity_date = :day",
            _ALERT_INSERT,
            ("alert_day", "alert_noid_day", "alert_all_day"),
            "alert_all_day",
            "alert_day",
            "alert_noid_day",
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
    # the cap left fresh wanted days for the next pass, or the room left waiting days out
    capped: bool = False
    first_cut: date | None = None  # the oldest fresh day the cap left out (None: none cut)
    gaps_left: int = 0  # never-completed fresh days the cap left out
    target_days_built: int = 0  # identity-scoped days rebuilt (not in days_built)
    targets_left: int = 0  # targets with queued work left after the pass
    # targets that built at least one day and ended with no continuation (a target with no day to build,
    # claimed at once, is not counted: it is no sign the queue moved)
    targets_finished: int = 0
    # the oldest waiting rebuild_id among the targets the pass did not reach (None: none waiting)
    queue_head: int | None = None
    # (identity, first day left out) of the target the budget split, else None
    continuation: tuple[int | None, date] | None = None
    crossover_days: int = (
        0  # days promoted from identity targets to the full-day plan (in days_built)
    )
    # unreached targets whose leading days the promoted days covered: rows claimed, one continuation queued
    targets_advanced: int = 0
    # per-target failures of the pass (the table's other targets still ran); empty when none failed
    failures: tuple[Exception, ...] = ()
    # waiting days the room left out of the pass, and days the day stop left untried
    waiting_left: int = 0
    stopped: bool = False  # the first two builds of the pass failed: nothing else was built
    # the pass's day builds ended early (two failed day builds in a row, or the pass stopped); untried days wait
    days_stopped: bool = False
    # days built outside the lookback tier this pass (fresh backlog, promoted and waiting days)
    backlog_built: int = 0
    # full days that failed this pass (planned fresh, promoted and waiting; they wait); target failures
    # are not counted. Days left out = gaps_left + waiting_left + days_failed
    days_failed: int = 0


class RollupFailedError(Exception):
    """One or more tables failed in a pass; the others were still built. ``tables`` names the failed
    ones and ``causes`` holds their exceptions, in the same order (the first is also ``__cause__``)."""

    def __init__(self, tables: list[str], causes: Sequence[BaseException] = ()) -> None:
        super().__init__("rollup failed for: " + ", ".join(tables))
        self.tables = tables
        self.causes = list(causes)


@dataclass(frozen=True, slots=True)
class QueueRow:
    rebuild_id: int
    scope: str
    source_identity_id: int | None
    from_day: date | None


@dataclass(frozen=True, slots=True)
class TargetWork:
    """One identity's (or the no-identity target's) rebuild: ``days`` to build now, oldest first, then
    ``row_ids`` are marked processed. ``continue_from`` is the first day the budget left out (a
    continuation row is queued for it), else None."""

    identity_id: int | None
    scope: str
    row_ids: tuple[int, ...]
    days: list[date]
    continue_from: date | None = None


@dataclass(frozen=True, slots=True)
class TargetAdvance:
    """An unreached target whose leading qualifying days this pass builds anyway (crossover or full plan): its
    ``row_ids`` are claimed and, when ``from_day`` is set, one continuation row starts there (the first
    qualifying day not covered)."""

    identity_id: int | None
    scope: str
    row_ids: tuple[int, ...]
    from_day: date | None


@dataclass(frozen=True, slots=True)
class TargetPlan:
    work: list[TargetWork]  # in the order to run them
    left: int  # targets with queued work left after the pass: continued ones and ones not reached
    promoted: list[date] = field(default_factory=list)  # days to build in full instead (crossover)
    finished: int = 0  # targets in ``work`` that have days to build and end with no continuation
    head: int | None = None  # oldest waiting rebuild_id among the targets not reached or advanced
    continuation: tuple[int | None, date] | None = (
        None  # (identity, first day left out) of the split
    )
    advance: list[TargetAdvance] = field(default_factory=list)  # in the targets' queue order


def _cover_resume(
    first: date | None,
    yesterday: date,
    done: Collection[date],
    full: Collection[date],
    promoted: Collection[date],
) -> tuple[bool, date | None]:
    """Walk a target's complete days from ``first``: ``(True, day)`` when promoted days lead them (only
    promoted or full-plan days before ``day``, at least one promoted), ``day`` being the first one nothing
    builds (None: none left). ``(False, None)`` when no promoted day leads."""
    if first is None:
        return False, None
    seen = False
    for i in range((yesterday - first).days + 1):
        day = first + timedelta(days=i)
        if day not in done:
            continue
        if day in promoted:
            seen = True
        elif day not in full:
            return seen, day
    return seen, None


def _target_days(
    first: date | None, yesterday: date, done: Collection[date], full: Collection[date]
) -> Iterator[date]:
    """The qualifying days of a target, oldest first, produced lazily."""
    if first is None:
        return
    for i in range((yesterday - first).days + 1):
        day = first + timedelta(days=i)
        if day in done and day not in full:
            yield day


def plan_targets(
    rows: Sequence[QueueRow],
    *,
    start: date | None,
    today: date,
    complete: Collection[date],
    full_days: Collection[date],
    budget: int,
    day_scope: str,
    noid_scope: str,
    crossover: int | None = None,
    room: int = 0,
    full_budget: bool = True,
) -> TargetPlan:
    """The identity-scoped rebuilds of one pass, oldest waiting first, at most ``budget`` days in all.

    A target is one identity (``day_scope`` rows) or the records naming no identity (``noid_scope``
    rows). Its days run from the earliest ``from_day`` of its rows (``None`` = ``start``, clamped up to
    ``start``) to yesterday, less the days that are not complete (the full build handles those) and the
    days of this pass's full plan. Targets are ordered by their oldest row, so a target that keeps getting
    new old rows does not delay one that waited longer. A target that alone exceeds the budget (it is
    first, nothing else ran) builds its oldest days, is finished, and gets a continuation from the first
    day left out. Once other target work ran, a target that does not fit the rest of the budget is not
    started (it is first next pass), so a churning large target cannot restart the same days forever;
    targets after it are left untouched, except that targets with no day to build are finished.
    ``full_budget=False`` says other work already ran in this pass (a replan after failures): ``budget`` is
    then only what is left, so no target is split, and an oversized first one is left for the next pass.

    Crossover: a day wanted by at least ``crossover`` targets is built in full instead (one statement for
    every identity beats that many per-identity ones). The promoted days are the oldest ``room`` qualifying
    days from the first day that many targets want (demand only grows with the day), one contiguous block,
    so the targets that start inside it advance. A promoted build touches no queue row, so a target the
    pass does not reach whose leading days were covered (by promoted or full-plan days) is returned in
    ``advance``: its rows are claimed and one continuation starts at its first uncovered day; without that
    the next pass would promote the same days again.
    """
    yesterday = today - timedelta(days=1)
    groups: dict[int | None, list[QueueRow]] = {}
    for row in rows:
        if row.scope == day_scope or row.scope == noid_scope:
            key = row.source_identity_id if row.scope == day_scope else None
            groups.setdefault(key, []).append(row)
    done = set(complete)
    full = set(full_days)
    plan_full = set(full)
    order = sorted(groups.items(), key=lambda kv: min(r.rebuild_id for r in kv[1]))
    firsts: dict[int | None, date | None] = {}
    for identity, group in order:
        firsts[identity] = (
            min(start if r.from_day is None else max(r.from_day, start) for r in group)
            if start is not None and start <= yesterday
            else None
        )
    promoted: list[date] = []
    if crossover is not None and room > 0:
        wanted = sorted(f for f in firsts.values() if f is not None and f <= yesterday)
        if len(wanted) >= crossover:
            promoted = list(
                islice(_target_days(wanted[crossover - 1], yesterday, done, full), room)
            )
            full |= set(promoted)
    promoted_set = set(promoted)
    work: list[TargetWork] = []
    advance: list[TargetAdvance] = []
    left = 0
    head: int | None = None
    continuation: tuple[int | None, date] | None = None
    remaining = budget
    for identity, group in order:
        # at most remaining + 1 days: enough to see whether the target fits and where it would continue
        days = list(islice(_target_days(firsts[identity], yesterday, done, full), remaining + 1))
        ids = tuple(sorted(r.rebuild_id for r in group))
        scope = day_scope if identity is not None else noid_scope
        unreached = False
        if days and remaining <= 0:
            unreached = True  # its rows stay as they are
        elif len(days) > remaining:
            if remaining < budget or not full_budget:
                unreached = True  # other work ran and it does not fit: first next pass
                remaining = 0  # the targets behind it wait too
            else:
                work.append(TargetWork(identity, scope, ids, days[:remaining], days[remaining]))
                continuation = (identity, days[remaining])
                remaining = 0
                left += 1
                continue
        if unreached:
            left += 1
            if promoted_set:
                covered, resume = _cover_resume(
                    firsts[identity], yesterday, done, plan_full, promoted_set
                )
                if covered:
                    advance.append(TargetAdvance(identity, scope, ids, resume))
                    continue
            head = ids[0] if head is None else min(head, ids[0])
            continue
        remaining -= len(days)
        work.append(TargetWork(identity, scope, ids, days))
    finished = sum(1 for w in work if w.continue_from is None and w.days)
    return TargetPlan(work, left, promoted, finished, head, continuation, advance)


async def _read_queue(engine: AsyncEngine, spec: RollupTable) -> list[QueueRow]:
    if not spec.scopes:
        return []
    async with transaction(engine, ACTOR) as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT rebuild_id, scope, source_identity_id, from_day FROM summary.rebuild_queue "
                    "WHERE processed_at IS NULL AND scope = ANY(CAST(:scopes AS text[])) "
                    "ORDER BY rebuild_id"
                ),
                {"scopes": list(spec.scopes)},
            )
        ).all()
    return [QueueRow(r[0], r[1], r[2], r[3]) for r in rows]


def render_insert(sql: str, mode: str) -> str:
    """``mode``: ``all`` (every identity), ``id`` (``:sid``) or ``noid`` (no identity)."""
    for alias in ("e", "t", "a"):
        if mode == "all":
            pred = ""
        else:
            pred = f"AND {alias}.source_identity_id " + ("= :sid" if mode == "id" else "IS NULL")
        sql = sql.replace("{ident_" + alias + "}", pred)
    return sql


def _day_params(day: date) -> dict[str, object]:
    d0 = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return {"day": day, "d0": d0, "d1": d0 + timedelta(days=1)}


async def _lock_day(conn: AsyncConnection, spec: RollupTable, day: date) -> None:
    await conn.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
        {"k": f"rollup:{spec.name}:{day.isoformat()}"},
    )


async def _build_day(conn: AsyncConnection, spec: RollupTable, day: date) -> int:
    await _lock_day(conn, spec, day)
    await conn.execute(text(spec.delete_sql), {"day": day})
    written = (
        await conn.execute(text(render_insert(spec.insert_sql, "all")), _day_params(day))
    ).rowcount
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


async def _build_target_day(
    conn: AsyncConnection, spec: RollupTable, day: date, identity_id: int | None
) -> int:
    """One identity's rows of one (complete) day: same lock as the full day, ``day_state`` untouched."""
    await _lock_day(conn, spec, day)
    params = _day_params(day)
    if identity_id is None:
        await conn.execute(text(spec.delete_sql + " AND source_identity_id IS NULL"), {"day": day})
        return (await conn.execute(text(render_insert(spec.insert_sql, "noid")), params)).rowcount
    await conn.execute(
        text(spec.delete_sql + " AND source_identity_id = :sid"), {"day": day, "sid": identity_id}
    )
    params["sid"] = identity_id
    return (await conn.execute(text(render_insert(spec.insert_sql, "id")), params)).rowcount


_RESOLVED = "resolved:"  # prefix of the ``starts`` entries holding a table's resolved start


async def _resolve_start(
    conn: AsyncConnection,
    spec: RollupTable,
    queue_from: Sequence[date | None],
    starts: dict[str, date | None] | None,
) -> date | None:
    """The first day to consider when ``CEM_ROLLUP_START_DATE`` is unset.

    Days already recorded bound it (a scan of every partition only for a table never built), and the
    queue lowers it for back-dated records: a queue row with no ``from_day`` means the whole history
    (the first real record); a ``from_day`` earlier than the first real record is clamped up to it,
    so a bogus source timestamp cannot add years of empty days. ``alert_step_daily`` has no queue of
    its own and takes the start ``alert_daily`` resolved in the same pass.
    """

    async def real_start() -> date | None:  # one scan per pass, shared by the two alert tables
        if starts is not None and spec.start_sql in starts:
            return starts[spec.start_sql]
        found = (await conn.execute(text(spec.start_sql))).scalar()
        if starts is not None:
            starts[spec.start_sql] = found
        return found

    first_done = (
        await conn.execute(
            text("SELECT min(day) FROM summary.day_state WHERE summary_table = :t"),
            {"t": spec.name},
        )
    ).scalar()
    shared = starts.get(_RESOLVED + spec.start_sql) if starts is not None else None
    if first_done is None and shared is None:
        return await real_start()
    start = min(d for d in (first_done, shared) if d is not None)
    if None in queue_from:
        first_record = await real_start()
        if first_record is not None:
            start = first_record
    older = [d for d in queue_from if d is not None and d < start]
    if older:
        first_record = await real_start()
        if first_record is not None:
            start = min(start, max(min(older), first_record))
    return start


async def _claim(conn: AsyncConnection, ids: Sequence[int]) -> None:
    await conn.execute(
        text(
            "UPDATE summary.rebuild_queue SET processed_at = now() "
            "WHERE rebuild_id = ANY(CAST(:ids AS bigint[])) AND processed_at IS NULL"
        ),
        {"ids": list(ids)},
    )


async def _ensure_rows(engine: AsyncEngine, spec: RollupTable, days: Sequence[date]) -> None:
    """Give every day with no ``day_state`` row a ``building`` row, in one statement: the table's start (the
    earliest row) then covers every day the pass plans, even after a crash. Existing rows are untouched."""
    todo = sorted(set(days))
    if not todo:
        return
    async with transaction(engine, ACTOR) as conn:
        await conn.execute(
            text(
                "INSERT INTO summary.day_state (summary_table, day, status) "
                "SELECT CAST(:t AS text), u.d, 'building' "
                "FROM unnest(CAST(:days AS date[])) AS u(d) "
                "ON CONFLICT (summary_table, day) DO NOTHING"
            ),
            {"t": spec.name, "days": todo},
        )


async def _mark_waiting(engine: AsyncEngine, spec: RollupTable, days: Sequence[date]) -> None:
    """Make days the pass planned and did not build (failed or untried) wait, in one statement and its own
    transaction (a failure here is not caught: it aborts the table). A day with no row becomes ``building``
    (a gap inside the table's start, not complete for Cube); a row loses its ``completed_at`` and keeps its
    status (a complete day keeps its rows and its earlier totals in Cube)."""
    todo = sorted(set(days))
    if not todo:
        return
    async with transaction(engine, ACTOR) as conn:
        await conn.execute(
            text(
                "INSERT INTO summary.day_state (summary_table, day, status) "
                "SELECT CAST(:t AS text), u.d, 'building' "
                "FROM unnest(CAST(:days AS date[])) AS u(d) "
                "ON CONFLICT (summary_table, day) DO UPDATE SET completed_at = NULL"
            ),
            {"t": spec.name, "days": todo},
        )


async def _build_full_days(
    engine: AsyncEngine,
    settings: Settings,
    spec: RollupTable,
    days: Sequence[date],
    failures: list[Exception],
    ps: _PassState,
) -> tuple[int, list[date], list[date]]:
    """Each full day in its own transaction, in the order given (one retry for a lock timeout, deadlock or
    serialization failure). A day that still fails (a statement timeout, a resource limit, a data error) is
    logged as ``rollup_day_failed`` and kept in ``failures``, and the next day is built. ``ps`` is the
    pass's state: a committed build sets ``ps.built`` and ends the failure streak, a failed one extends it,
    and when ``ps.days_stopped`` (two failed day builds in a row, or the pass stopped) the days left are
    not tried. A systemic failure thus costs two statement timeouts, not one per day.

    Every day not built (failed or untried) is made to wait by one :func:`_mark_waiting` at the end. A lost
    connection raises at once (nothing is marked). Returns ``(rows, built days, days not built)``."""
    rows = 0
    built: list[date] = []
    not_built: list[date] = []
    for i, day in enumerate(days):
        if ps.days_stopped:
            not_built.extend(days[i:])
            break
        for attempt in (1, 2):
            try:
                async with transaction(
                    engine, ACTOR, statement_timeout_ms=settings.rollup_statement_timeout_ms
                ) as conn:
                    day_rows = await _build_day(conn, spec, day)
            except Exception as exc:
                if not _is_target_failure(exc):
                    raise
                if attempt == 1 and _is_transient(exc):
                    log.warning(
                        "rollup_day_retry",
                        table=spec.name,
                        day=day.isoformat(),
                        **error_fields(exc),
                    )
                    continue
                log.error(
                    "rollup_day_failed", table=spec.name, day=day.isoformat(), **error_fields(exc)
                )
                failures.append(exc)
                not_built.append(day)
                ps.failed(spec, day=True)
                break
            rows += day_rows
            built.append(day)
            ps.built = True
            ps.day_streak = 0
            break
    await _mark_waiting(engine, spec, not_built)
    return rows, built, not_built


_turns: dict[str, int] = {}


def _next_turn(table: str) -> int:
    """The rotation counter of a table's waiting days: starts at the clock (milliseconds, so a restarted
    process does not always start the rotation at the same day) and grows by one per pass."""
    turn = _turns.get(table)
    if turn is None:
        turn = time.time_ns() // 1_000_000
    _turns[table] = turn + 1
    return turn


async def _read_state(
    engine: AsyncEngine,
    spec: RollupTable,
    starts: dict[str, date | None] | None,
    queue: Sequence[QueueRow],
    settings: Settings,
) -> tuple[date | None, dict[date, datetime | None]]:
    """The table's first day and its recorded days: ``completed_at`` of each, ``None`` for a day waiting for a
    retry (``building``, or complete with no ``completed_at``: Cube still counts it)."""
    async with transaction(engine, ACTOR) as conn:
        start = settings.rollup_start_date
        if start is None:
            # every scope lowers the start: a back-dated record becomes a gap and is built in full
            start = await _resolve_start(conn, spec, [r.from_day for r in queue], starts)
            if starts is not None:
                starts.setdefault(_RESOLVED + spec.start_sql, start)
        state: dict[date, datetime | None] = {
            r[0]: r[1]
            for r in (
                await conn.execute(
                    text(
                        "SELECT day, CASE WHEN status = 'complete' THEN completed_at END "
                        "FROM summary.day_state WHERE summary_table = :t"
                    ),
                    {"t": spec.name},
                )
            ).all()
        }
    return start, state


async def _claim_all_day(
    engine: AsyncEngine, spec: RollupTable, ids: Sequence[int], cont: date | None
) -> None:
    """Claim the ``*_all_day`` rows read at pass start and queue the cap continuation, in one transaction."""
    async with transaction(engine, ACTOR) as conn:
        if ids:
            await _claim(conn, ids)
        if cont is not None:
            await conn.execute(
                text(
                    "INSERT INTO summary.rebuild_queue (scope, from_day, reason) "
                    "VALUES (:scope, :d, 'rollup_cap_continuation')"
                ),
                {"scope": spec.all_day_scope, "d": cont},
            )


def _queue_targets(spec: RollupTable, rows: Sequence[QueueRow]) -> tuple[int, int | None]:
    """``(targets, oldest rebuild_id)`` of the identity-scoped rows given: what a stopped pass leaves."""
    keys: set[int | None] = set()
    head: int | None = None
    for r in rows:
        if r.scope == spec.day_scope:
            keys.add(r.source_identity_id)
        elif r.scope == spec.noid_scope:
            keys.add(None)
        else:
            continue
        head = r.rebuild_id if head is None else min(head, r.rebuild_id)
    return len(keys), head


async def rollup_table(
    engine: AsyncEngine,
    settings: Settings,
    spec: RollupTable,
    today: date,
    starts: dict[str, date | None] | None = None,
) -> TableResult:
    """One table's pass: read the queue and ``day_state``, plan (:func:`select_days`), then build, in order:

    1. the planned fresh days (not waiting), newest first, after giving each a ``day_state`` row;
    2. the ``*_all_day`` rows read at pass start are claimed and the cap continuation queued, always
       (even when the pass stopped; every day left is then waiting or covered by the continuation);
    3. the identity targets and promoted days (:func:`_run_targets`), unless the pass stopped (their rows
       stay; the result reports them from the queue);
    4. the waiting days, last.

    Every day a phase planned and did not build waits (see :func:`_build_full_days`). Two failed day
    builds in a row end the day builds; two failed builds with nothing built end the pass (``stopped``).
    ``starts`` caches the table-scan start query's answer for the rest of the pass (shared by the two
    alert tables)."""
    started = time.monotonic()
    queue = await _read_queue(engine, spec)
    start, state = await _read_state(engine, spec, starts, queue, settings)
    complete = {d for d, at in state.items() if at is not None}
    retry = set(state) - complete  # waiting: built after the others, with what room is left
    all_rows = [r for r in queue if r.scope == spec.all_day_scope]
    cap = settings.rollup_max_days
    plan = select_days(
        start=start,
        today=today,
        complete=complete,
        queue_from=[r.from_day for r in all_rows],
        lookback=settings.rollup_lookback_days,
        cap=cap,
        retry=retry,
        turn=_next_turn(spec.name),
    )
    ps = _PassState()
    day_failures: list[Exception] = []
    await _ensure_rows(engine, spec, plan.days)
    rows, built_days, not_built = await _build_full_days(
        engine, settings, spec, sorted(plan.days, reverse=True), day_failures, ps
    )
    # a day not built waits now: not a day the targets may build
    complete.difference_update(not_built)
    # days the day stop left untried (not built, not failed) wait and are counted as left out
    untried = len(not_built) - len(day_failures)
    # every day of the claimed rows is built, waiting, or covered by the continuation (the cut days)
    claim_ids = [r.rebuild_id for r in all_rows]
    cont = plan.first_cut if spec.all_day_scope else None
    if claim_ids or cont is not None:
        await _claim_all_day(engine, spec, claim_ids, cont)
    claimed = len(claim_ids)
    run = _TargetRun()
    if spec.day_scope and spec.noid_scope:
        if ps.stopped:
            run.left, run.head = _queue_targets(spec, queue)
        else:
            run = await _run_targets(
                engine,
                settings,
                spec,
                queue,
                start=start,
                today=today,
                complete=complete,
                full_days=[*plan.days, *plan.retry],
                room=0 if ps.days_stopped else max(0, cap - len(plan.days) - len(plan.retry)),
                ps=ps,
            )
        rows += run.rows
        claimed += run.claimed
    failed_before = len(day_failures)
    wait_rows, wait_built, wait_not_built = await _build_full_days(
        engine, settings, spec, plan.retry, day_failures, ps
    )
    untried += len(wait_not_built) - (len(day_failures) - failed_before)
    waiting_left = plan.waiting_left + untried + run.untried
    rows += wait_rows
    # the recent tier of select_days is yesterday plus the last `lookback` days: older built days are backlog
    recent_cut = today - timedelta(days=max(settings.rollup_lookback_days, 1))
    # days built outside the lookback tier this pass (fresh backlog, promoted and waiting days)
    backlog_built = sum(1 for d in built_days if d < recent_cut) + run.promoted + len(wait_built)
    result = TableResult(
        spec.name,
        len(built_days) + len(wait_built) + run.promoted,
        rows,
        claimed,
        round((time.monotonic() - started) * 1000),
        plan.first_cut is not None or waiting_left > 0,
        plan.first_cut,
        plan.gaps_left,
        run.days,
        run.left,
        run.finished,
        run.head,
        run.continuation,
        run.promoted,
        run.advanced,
        (*day_failures, *run.day_failures, *run.failures),
        waiting_left,
        ps.stopped,
        ps.days_stopped,
        backlog_built,
        len(day_failures) + len(run.day_failures),
    )
    log.info(
        "rollup_table",
        table=result.table,
        days_built=result.days_built,
        target_days_built=result.target_days_built,
        targets_left=result.targets_left,
        targets_finished=result.targets_finished,
        targets_advanced=result.targets_advanced,
        crossover_days=result.crossover_days,
        rows_written=result.rows_written,
        queue_claimed=result.queue_claimed,
        capped=result.capped,
        waiting_left=result.waiting_left,
        stopped=result.stopped,
        days_stopped=result.days_stopped,
        backlog_built=result.backlog_built,
        target_failures=len(run.failures),
        day_failures=result.days_failed,
        duration_ms=result.duration_ms,
    )
    return result


#: SQLSTATEs retried once: a lock timeout, a deadlock or a serialization failure (a rerun can pass).
_RETRY_SQLSTATES = frozenset({"55P03", "40P01", "40001"})
#: Failures of one day or target, not of the database: the retryable ones, a statement timeout (57014, never
#: retried: it would time out again) and resource limits (53200 out of memory, 53400 configuration limit,
#: 54000 program limit, 54001 statement too complex). psycopg files them under OperationalError, which
#: ``is_db_unavailable`` counts; 53100 (disk full), 57P01 and connection errors still abort the table.
_TARGET_SQLSTATES = _RETRY_SQLSTATES | {"57014", "53200", "53400", "54000", "54001"}
#: Extra full-plan rounds in one pass after targets failed (each leaves the failed identities out).
MAX_REPLANS = 3
#: Failed day builds in a row after which the day builds of the pass stop; also the failed builds, with
#: nothing built, after which the whole pass of a table stops.
MAX_FAILED_DAYS_IN_A_ROW = 2


def _is_transient(exc: BaseException) -> bool:
    """A lock timeout, deadlock or serialization failure: worth one retry, never a lost connection."""
    return is_db_unavailable(exc) and db_error_details(exc)[0] in _RETRY_SQLSTATES


def _is_target_failure(exc: BaseException) -> bool:
    """One day's or target's failure (log it, keep or leave its rows, go on) rather than the database being gone."""
    return not is_db_unavailable(exc) or db_error_details(exc)[0] in _TARGET_SQLSTATES


@dataclass(slots=True)
class _PassState:
    """What one table's pass has built and failed so far (shared by the fresh, promoted, target and waiting
    phases). ``built``: some build committed (a full, promoted, waiting or target day). ``failures``: builds
    failed. ``day_streak``: day builds failed in a row (a committed day build resets it; a target build
    neither resets nor adds)."""

    built: bool = False
    failures: int = 0
    day_streak: int = 0
    announced: bool = False

    @property
    def stopped(self) -> bool:
        """The first builds of the pass failed and nothing was built: nothing more is built (the ``*_all_day`` claim and continuation still run)."""
        return not self.built and self.failures >= MAX_FAILED_DAYS_IN_A_ROW

    @property
    def days_stopped(self) -> bool:
        """No more day builds this pass: the pass stopped, or two day builds failed in a row."""
        return self.stopped or self.day_streak >= MAX_FAILED_DAYS_IN_A_ROW

    def failed(self, spec: RollupTable, *, day: bool) -> None:
        self.failures += 1
        if day:
            self.day_streak += 1
        if self.stopped and not self.announced:
            self.announced = True
            log.warning("rollup_pass_stopped", table=spec.name, failures=self.failures)


def _stopped(ps: _PassState) -> bool:
    """``ps.stopped``, read afresh (a type checker would keep the answer of an earlier check across awaits)."""
    return ps.stopped


@dataclass(slots=True)
class _TargetRun:
    rows: int = 0
    days: int = 0  # identity-scoped days built
    claimed: int = 0
    promoted: int = 0
    advanced: int = 0
    finished: int = 0
    left: int = 0
    head: int | None = None
    continuation: tuple[int | None, date] | None = None
    failures: list[Exception] = field(default_factory=list)
    day_failures: list[Exception] = field(default_factory=list)  # promoted days that failed
    untried: int = 0  # promoted days the day stop left untried; they wait


async def _queue_continuations(
    conn: AsyncConnection, items: Sequence[tuple[str, int | None, date]], reason: str
) -> None:
    """One INSERT, in the order given: rebuild_id (the queue's FIFO order) follows it."""
    await conn.execute(
        text(
            "INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason) "
            "SELECT u.scope, u.sid, u.d, CAST(:reason AS text) "
            "FROM unnest(CAST(:scopes AS text[]), CAST(:sids AS bigint[]), CAST(:days AS date[])) "
            "WITH ORDINALITY AS u(scope, sid, d, n) ORDER BY u.n"
        ),
        {
            "reason": reason,
            "scopes": [i[0] for i in items],
            "sids": [i[1] for i in items],
            "days": [i[2] for i in items],
        },
    )


async def _build_target(
    engine: AsyncEngine,
    spec: RollupTable,
    work: TargetWork,
    built: list[int],
    statement_timeout_ms: int | None = None,
    ps: _PassState | None = None,
) -> None:
    """The target's days, each in its own transaction; a transient failure of a day is retried once.

    ``built`` is ``[days, rows]``, updated after every committed day, so a target that fails late still
    reports what it built (the caller charges those days to the budget). A committed day sets ``ps.built``."""
    for day in work.days:
        for attempt in (1, 2):
            try:
                async with transaction(
                    engine, ACTOR, statement_timeout_ms=statement_timeout_ms
                ) as conn:
                    rows = await _build_target_day(conn, spec, day, work.identity_id)
                built[0] += 1
                built[1] += rows
                if ps is not None:
                    ps.built = True
                break
            except Exception as exc:
                if attempt == 2 or not _is_transient(exc):
                    raise
                log.warning(
                    "rollup_target_retry",
                    table=spec.name,
                    identity_id=work.identity_id,
                    **error_fields(exc),
                )


async def _keep_progress(
    engine: AsyncEngine, spec: RollupTable, work: TargetWork, failing_day: date
) -> int:
    """A target failed (after building some days or none): claim its rows and queue one continuation from the
    failing day, in one transaction, so the next pass does not rebuild the days it built, and the target goes to
    the back of the line (the continuation's ``rebuild_id`` is the newest). If this write fails too the rows
    stay unclaimed (a retry from the start); only a lost database connection is raised. Returns the number of
    queue rows claimed."""
    try:
        async with transaction(engine, ACTOR) as conn:
            await _claim(conn, list(work.row_ids))
            await conn.execute(
                text(
                    "INSERT INTO summary.rebuild_queue (scope, source_identity_id, from_day, reason) "
                    "VALUES (:scope, :sid, :d, 'rollup_cap_continuation')"
                ),
                {"scope": work.scope, "sid": work.identity_id, "d": failing_day},
            )
        return len(work.row_ids)
    except Exception as exc:
        if not _is_target_failure(exc):
            raise
        log.error(
            "rollup_target_progress_lost",
            table=spec.name,
            identity_id=work.identity_id,
            **error_fields(exc),
        )
        return 0


async def _run_targets(
    engine: AsyncEngine,
    settings: Settings,
    spec: RollupTable,
    queue: Sequence[QueueRow],
    *,
    start: date | None,
    today: date,
    complete: Collection[date],
    full_days: Sequence[date],
    room: int,
    ps: _PassState,
) -> _TargetRun:
    """Plan and run one pass of identity targets (see :func:`plan_targets`); ``room`` is what the pass's day
    cap leaves for promoted days (0 once the day builds stopped), ``ps`` the pass's state.

    Promoted days are built first, by the same :func:`_build_full_days` as the planned days (same stop
    rules): one that fails, or is not reached, waits in ``day_state`` (still complete for Cube; its full
    rebuild covers every identity) and is counted with the day failures. If that stopped the pass (nothing
    built and two builds failed) no target runs: every target keeps its rows and is reported from the queue.
    Otherwise the covered targets the budget does not reach are advanced (their claim and continuations in
    one transaction, always: a promoted day is built or waiting). A target that fails (a statement error, a
    timeout, a lock or deadlock) after one retry is logged and goes to the back of the line: its rows are
    claimed and one continuation queued from its failing day, whether it built days first or none
    (:func:`_keep_progress`); the rest of the budget is planned again without it (at most ``MAX_REPLANS``
    times), so one bad target never blocks the others. Before each target and each replan the pass state is
    checked: once stopped, the targets not yet run keep their rows. Only a lost database connection aborts
    the table."""
    assert spec.day_scope and spec.noid_scope  # noqa: S101
    day_scope, noid_scope = spec.day_scope, spec.noid_scope
    out = _TargetRun()
    plan = plan_targets(
        queue,
        start=start,
        today=today,
        complete=complete,
        full_days=full_days,
        budget=settings.rollup_max_target_days,
        day_scope=day_scope,
        noid_scope=noid_scope,
        crossover=settings.rollup_target_crossover,
        room=room,
    )
    failed_before = len(out.day_failures)
    day_rows, promoted, not_built = await _build_full_days(
        engine, settings, spec, plan.promoted, out.day_failures, ps
    )  # wanted by many targets: one full build each, before the targets; one not built waits
    out.rows += day_rows
    out.promoted = len(promoted)
    out.untried = len(not_built) - (len(out.day_failures) - failed_before)
    if ps.stopped:
        out.left, out.head = _queue_targets(spec, queue)
        return out
    attempted = [*full_days, *plan.promoted]  # a promoted day not built is no target day either
    handled: set[int] = set()  # queue rows whose target is done (claimed, or about to be)
    if plan.advance:
        ids = [i for a in plan.advance for i in a.row_ids]
        async with transaction(engine, ACTOR) as conn:  # the claim and the continuations together
            await _claim(conn, ids)
            conts = [(a.scope, a.identity_id, a.from_day) for a in plan.advance if a.from_day]
            if conts:
                await _queue_continuations(conn, conts, "rollup_crossover_continuation")
        handled.update(ids)
        out.claimed += len(ids)
        out.advanced = len(plan.advance)
    advanced_left = sum(1 for a in plan.advance if a.from_day is not None)
    failed: dict[int | None, int] = {}  # identity -> its oldest queue row
    kept: tuple[int | None, date] | None = None  # a failed target's kept progress: where it resumes
    budget = settings.rollup_max_target_days
    pending: list[int] = []  # finished (and no-day) targets' rows, claimed together
    rounds = 0
    halted = False
    try:
        while True:
            new_failures = False
            for work in plan.work:
                if _stopped(ps):
                    halted = True
                    break
                built = [0, 0]  # days and rows this target committed, also when it fails late
                try:
                    await _build_target(
                        engine, spec, work, built, settings.rollup_statement_timeout_ms, ps
                    )
                except (
                    Exception
                ) as exc:  # log it; it goes to the back of the line; the other targets still run
                    out.days += built[0]  # what it built is spent budget all the same
                    out.rows += built[1]
                    budget -= built[0]
                    if not _is_target_failure(exc):
                        raise
                    failing_day = work.days[built[0]]
                    log.error(
                        "rollup_target_failed",
                        table=spec.name,
                        identity_id=work.identity_id,
                        days_built=built[0],
                        resume_from=failing_day.isoformat(),
                        **error_fields(exc),
                    )
                    out.failures.append(exc)
                    ps.failed(spec, day=False)
                    failed[work.identity_id] = work.row_ids[0]
                    kept_rows = await _keep_progress(engine, spec, work, failing_day)
                    out.claimed += kept_rows
                    if kept_rows:
                        kept = (work.identity_id, failing_day)
                    new_failures = True
                    continue
                out.rows += built[1]
                out.days += built[0]
                budget -= built[0]
                handled.update(work.row_ids)
                if work.continue_from is None:
                    pending.extend(work.row_ids)
                    out.finished += 1 if work.days else 0
                    continue
                async with transaction(engine, ACTOR) as conn:  # continuation and claim together
                    await _claim(conn, [*work.row_ids, *pending])
                    await conn.execute(
                        text(
                            "INSERT INTO summary.rebuild_queue "
                            "(scope, source_identity_id, from_day, reason) "
                            "VALUES (:scope, :sid, :d, 'rollup_cap_continuation')"
                        ),
                        {"scope": work.scope, "sid": work.identity_id, "d": work.continue_from},
                    )
                out.claimed += len(work.row_ids) + len(pending)
                pending = []
            if halted:
                break
            if plan.continuation is not None and plan.continuation[0] not in failed:
                out.continuation = plan.continuation
            if not new_failures or rounds >= MAX_REPLANS or budget <= 0:
                break
            if _stopped(ps):
                halted = True
                break
            rounds += 1
            rest = [
                r
                for r in queue
                if r.rebuild_id not in handled
                and (r.source_identity_id if r.scope == day_scope else None) not in failed
            ]
            plan = plan_targets(
                rest,
                start=start,
                today=today,
                complete=complete,
                full_days=attempted,
                budget=budget,
                day_scope=day_scope,
                noid_scope=noid_scope,
                # no target day charged yet (e.g. the failed targets built nothing): an oversized target
                # is still split, else a target failing at its first day would starve everything behind it
                full_budget=budget == settings.rollup_max_target_days,
            )
            if not plan.work:
                break
    except Exception:  # the database is gone, or the claim itself failed: keep what was finished
        if pending:
            with contextlib.suppress(Exception):
                async with transaction(engine, ACTOR) as conn:
                    await _claim(conn, pending)
        raise
    if pending:
        async with transaction(engine, ACTOR) as conn:
            await _claim(conn, pending)
        out.claimed += len(pending)
    if halted:
        # the pass stopped (nothing built, two builds failed): the targets not run keep their rows
        rest = [
            r
            for r in queue
            if r.rebuild_id not in handled
            and (r.source_identity_id if r.scope == day_scope else None) not in failed
        ]
        out.left, out.head = _queue_targets(spec, rest)
        out.left += len(failed) + advanced_left
        out.continuation = kept
        return out
    # what is still waiting: the last plan's unreached and split targets, the failed ones, the advanced
    # ones (a continuation each; the first plan already counted them in ``left``)
    split_failed = (
        plan.continuation is not None and plan.continuation[0] in failed
    )  # counted in plan.left
    out.left = plan.left + len(failed) - int(split_failed) + (advanced_left if rounds else 0)
    # the oldest row of a target the plan did not reach; a failing target's rows are claimed (its
    # continuation is the newest row), so the head moves on
    out.head = plan.head
    if (
        out.continuation is None
    ):  # no split moved on: a failed target's kept progress is the line's move
        out.continuation = kept
    return out


async def _run_pass(
    engine: AsyncEngine, settings: Settings, only: str | None, today: date | None
) -> tuple[list[TableResult], list[tuple[str, Exception]]]:
    """Every table of the pass, each on its own: ``(results, [(failed table, its exception)])``."""
    day = today or datetime.now(UTC).date()
    starts: dict[str, date | None] = {}
    results: list[TableResult] = []
    failed: list[tuple[str, Exception]] = []
    for spec in TABLES.values():
        if only is not None and spec.name != only:
            continue
        try:
            result = await rollup_table(engine, settings, spec, day, starts)
        except Exception as exc:  # one table failing must not stop the others; retried next pass
            log.error("rollup_table_failed", table=spec.name, **error_fields(exc))
            failed.append((spec.name, exc))
        else:
            results.append(
                result
            )  # a table with failed targets too: its partial result feeds the pause
            if result.failures:
                log.error(
                    "rollup_table_failed", table=spec.name, **error_fields(result.failures[0])
                )
                failed.append((spec.name, result.failures[0]))
    if failed:
        log.error("rollup_pass_failed", tables=[name for name, _ in failed], failed=len(failed))
    return results, failed


async def rollup_pass(
    engine: AsyncEngine,
    settings: Settings,
    *,
    only: str | None = None,
    today: date | None = None,
) -> list[TableResult]:
    """One pass over the tables (or just ``only``), in a fixed order. A failing table is logged and
    the rest still run; ``RollupFailedError`` (chained from the first failure, every failure in
    ``causes``) is raised at the end so a one-shot run exits non-zero: 3 when every failure is the
    database being unavailable, else 1."""
    results, failed = await _run_pass(engine, settings, only, today)
    if failed:
        raise RollupFailedError([n for n, _ in failed], [e for _, e in failed]) from failed[0][1]
    return results


CAPPED_PAUSE_S = 60.0
NOT_CONVERGING_PASSES = 3


@dataclass(frozen=True, slots=True)
class _TargetState:
    """What the last pass left of a table's identity targets (to judge the next pass against)."""

    left: int
    head: int | None
    continuation: tuple[int | None, date] | None


def _targets_progressed(before: _TargetState | None, r: TableResult) -> bool:
    """Did this pass move a table's identity targets on? A first look at waiting targets is news. Else yes
    when a target that built days finished (one with no day to build, claimed on the way, does not count: a
    churning split target would hide behind it), the crossover advanced targets, fewer targets are left, or work was built and the line moved: the oldest waiting
    queue row (``queue_head``) is later or gone, or the split target's continuation starts later. The count
    of targets alone is not enough: one target larger than the budget, or targets that each need several
    passes, leave it unchanged while every pass builds a full budget."""
    if (
        before is None
        or r.targets_finished > 0
        or r.targets_advanced > 0
        or r.targets_left < before.left
    ):
        return True
    if r.target_days_built <= 0:
        return False
    if before.head is not None and (r.queue_head is None or r.queue_head > before.head):
        return True
    cont, was = r.continuation, before.continuation
    if cont is not None and was is None:
        return True  # a target split or resumed (kept progress) where none was before
    return cont is not None and was is not None and cont[0] == was[0] and cont[1] > was[1]


async def rollup_loop(
    engine: AsyncEngine, settings: Settings, stop: asyncio.Event, *, only: str | None = None
) -> None:
    """Repeat the pass every ``rollup_interval_s`` until ``stop`` is set. After a pass in which a
    cut table made progress (cut: the cap left fresh days out, or the room left waiting days out; progress:
    its first left-out day moved later or went away, or fewer days were left out
    than the pass before, or its identity targets moved on, see :func:`_targets_progressed`, or it was not
    cut or had no targets left before) the pause is at most ``CAPPED_PAUSE_S``; a cut table that stands
    still (old queue rows keep re-queuing the same days, nothing built or finished) gets the full interval
    and, from the third such pass, a ``rollup_not_converging`` warning. A table that failed outright (an
    exception: a lost connection) is ignored for the pause; one with failing days or targets counts by
    what it did. Days left out are the never-built, the waiting (room and untried) and those that failed
    this pass. A pass that stopped never counts as moved (identity-target progress included); after a day
    stop (``days_stopped``, unless stopped) the cut counts as moved only on first sight, or when days outside
    the lookback tier were built (``backlog_built``) and the first left-out day is later or gone or fewer
    days are left out; identity-target progress still counts. A failing pass is logged and the loop goes on."""
    log.info("rollup_started", interval_s=settings.rollup_interval_s)
    # per cut table: (first_cut or None, never-built + waiting + failed days left out) last pass
    last_cut: dict[str, tuple[date | None, int]] = {}
    last_targets: dict[str, _TargetState] = {}  # per table with identity work left
    stalled: dict[str, int] = {}  # per capped table: consecutive capped passes without progress
    # per table: the split target's continuation and how many passes in a row it came back unchanged
    split: dict[str, tuple[tuple[int | None, date], int]] = {}
    while not stop.is_set():
        pause = settings.rollup_interval_s
        try:
            results, _failed = await _run_pass(engine, settings, only, None)
        except Exception as exc:  # e.g. the clock or the pass itself; never end the daemon
            log.error("rollup_pass_failed", error_type=type(exc).__name__)
        else:
            progressed = False
            for r in results:
                cut = r.capped
                if not cut and r.targets_left <= 0:
                    last_cut.pop(r.table, None)
                    last_targets.pop(r.table, None)
                    stalled.pop(r.table, None)
                    split.pop(r.table, None)
                    continue
                moved = False
                if cut:
                    before = last_cut.get(r.table)
                    # every wanted day the pass did not build
                    left = r.gaps_left + r.waiting_left + r.days_failed
                    last_cut[r.table] = (r.first_cut, left)
                    first_cut_moved = (
                        before is not None
                        and before[0] is not None
                        and (r.first_cut is None or r.first_cut > before[0])
                    )
                    cut_moved = before is not None and (left < before[1] or first_cut_moved)
                    if r.days_stopped:
                        # untried days move first_cut later without building: the cut counts only with
                        # days built outside the lookback tier
                        moved = before is None or (r.backlog_built > 0 and cut_moved)
                    else:
                        moved = before is None or cut_moved
                else:
                    last_cut.pop(r.table, None)
                if r.targets_left > 0:
                    moved = _targets_progressed(last_targets.get(r.table), r) or moved
                    last_targets[r.table] = _TargetState(
                        r.targets_left, r.queue_head, r.continuation
                    )
                else:
                    last_targets.pop(r.table, None)
                # the same split continuation (identity, first day left out) pass after pass is a churn, however
                # much else moves (other targets finishing must not hide it; when nothing moved the stall
                # warning above already says so)
                repeats = 0
                if r.continuation is None:
                    split.pop(r.table, None)
                else:
                    seen = split.get(r.table)
                    repeats = seen[1] + 1 if seen is not None and seen[0] == r.continuation else 1
                    split[r.table] = (r.continuation, repeats)
                if r.stopped:
                    # a stopped pass marks untried days waiting, so first_cut moves later with nothing built
                    moved = False
                if moved:
                    progressed = True
                    stalled[r.table] = 0
                else:
                    stalled[r.table] = stalled.get(r.table, 0) + 1
                    if stalled[r.table] >= NOT_CONVERGING_PASSES:
                        log.warning("rollup_not_converging", table=r.table, passes=stalled[r.table])
                if moved and repeats >= NOT_CONVERGING_PASSES and r.continuation is not None:
                    log.warning(
                        "rollup_not_converging",
                        table=r.table,
                        passes=repeats,
                        split_identity_id=r.continuation[0],
                        split_from_day=r.continuation[1].isoformat(),
                    )
            if progressed:
                pause = min(pause, CAPPED_PAUSE_S)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), pause)
    log.info("rollup_stopped")
