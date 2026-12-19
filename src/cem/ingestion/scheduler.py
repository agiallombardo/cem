"""Scheduler: each tick enqueues a 'scheduled' job for every feed that is due.

Selection is the pure :func:`cem.ingestion.scheduling.is_due`. The database enforces one active
live job per feed (unique partial index), so two schedulers (or a manual start racing a tick)
cannot double-enqueue (a tick waits for another's uncommitted insert, then skips that feed). Only feeds with a registered loader are scheduled.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import time
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.config import Settings
from cem.db.transaction import transaction
from cem.ingestion.cancelling import cancel_and_wait
from cem.ingestion.errors import JobBusyError
from cem.ingestion.jobs import JobStore
from cem.ingestion.registry import all_loaders
from cem.ingestion.scheduling import (
    FeedState,
    held_off_s,
    is_due,
    is_due_ignoring_hold,
    maintenance_due,
    retry_hold_s,
)
from cem.ingestion.service import PRIORITY
from cem.ingestion.store import sqlstate_of
from cem.logging import error_fields
from cem.repositories.feeds import list_feed_health, list_late_feeds

log = structlog.get_logger(__name__)

ERR_TICK_FAILED = "scheduler_tick_failed"
ERR_MAINTENANCE_FAILED = "scheduler_maintenance_failed"
ERR_FEED_LATE = "feed_late"
ERR_LATE_CHECK_FAILED = "feed_late_check_failed"

#: Rows per call of the key-batched purges (full_compare seen keys, parity scratch pairs). The shadow
#: purge drops a partition and has no batch.
PURGE_BATCH = 50_000

_PURGE_BEGIN = text(
    "SELECT job_id, state FROM landing.shadow_purge_begin(make_interval(days => :d))"
)
_PURGE_FINISH = text("SELECT landing.shadow_purge_finish(:job_id)")
# Re-read of one job's state after a failed detach (see purge_shadow): begin with the job named.
_PURGE_REREAD = text(
    "SELECT job_id, state FROM landing.shadow_purge_begin(make_interval(days => :d), :job_id)"
)


def _detach_sql(job_id: int, state: str) -> str | None:
    """The one autocommit statement that detaches a job's partition, or None when there is nothing
    to detach. The identifier is built from the integer job id only, never from a returned string:
    ``DETACH ... CONCURRENTLY`` for an attached partition, ``FINALIZE`` for one whose earlier detach
    was interrupted."""
    name = f"landing.shadow_record_j{int(job_id)}"
    if state == "attached":
        mode = "CONCURRENTLY"
    elif state == "detach_pending":
        mode = "FINALIZE"
    else:
        return None  # 'detached' or 'absent'
    return f"ALTER TABLE landing.shadow_record DETACH PARTITION {name} {mode}"


async def purge_shadow(engine: AsyncEngine, days: int, actor: str = "scheduler") -> int:
    """Drop the shadow partitions of jobs finished more than ``days`` ago (the database refuses < 30),
    one job at a time, in three steps, each resumable from the catalog state:

    1. ``landing.shadow_purge_begin`` (a transaction): picks the oldest due job, marks its purge
       started (from then on a parity run against it is refused) and reports its partition's state;
       no row means nothing is due.
    2. ``DETACH PARTITION ... CONCURRENTLY`` (or ``FINALIZE``), ONE statement in autocommit: it cannot
       run in a transaction block. It waits for older snapshots and blocks no row read or write.
    3. ``landing.shadow_purge_finish`` (a transaction): drops the detached table, stamps the job.

    Returns the approximate number of rows dropped. ``actor`` is recorded as the transaction's actor
    (the scheduler, or ``cli/<person>`` for a manual purge). A failure raises: the next call resumes
    the job where it stopped.
    """
    total = 0
    jobs = 0
    while True:
        async with transaction(engine, actor) as conn:
            row = (await conn.execute(_PURGE_BEGIN, {"d": days})).first()
        if row is None:
            break  # nothing is due
        job_id, state = int(row[0]), str(row[1])
        detach = _detach_sql(job_id, state)
        previous_state: str | None = None  # set when a concurrent purger moved the job on
        if detach is not None:
            try:
                autocommit = engine.execution_options(isolation_level="AUTOCOMMIT")
                async with autocommit.connect() as conn:
                    await conn.execute(text(detach))
            except Exception as exc:
                # A concurrent purger (the CLI next to the scheduler) may have detached, finished or
                # even stamped this job since our begin: read the state again before failing. No row
                # (stamped, or locked by the other purger's begin) or a partition that is detached /
                # absent means the job is handled: go on. Still attached / detaching: a real failure.
                try:
                    async with transaction(engine, actor) as conn:
                        again = (
                            await conn.execute(_PURGE_REREAD, {"d": days, "job_id": job_id})
                        ).first()
                except Exception:
                    raise exc from None  # cannot tell: report the detach's own error
                if again is not None and _detach_sql(job_id, str(again[1])) is not None:
                    raise
                log.info(
                    "shadow_detach_handled_elsewhere",
                    job_id=job_id,
                    partition_state=str(again[1]) if again is not None else "none",
                    previous_state=state,
                    error_type=type(exc).__name__,  # value-free: the message can echo SQL
                    sqlstate=sqlstate_of(exc),  # None when the error carries none
                )
                if again is not None:
                    previous_state, state = state, str(again[1])
                if again is None:
                    continue  # nothing left of this job for us (stamped by the other purger)
        async with transaction(engine, actor) as conn:
            total += int((await conn.execute(_PURGE_FINISH, {"job_id": job_id})).scalar_one())
        jobs += 1
        # partition_state: the state the job was finished from (the re-read one when a concurrent
        # purger moved it on, then previous_state is the state this purger began with).
        log.info(
            "shadow_job_purged",
            job_id=job_id,
            partition_state=state,
            **({"previous_state": previous_state} if previous_state is not None else {}),
        )
    log.info("shadow_purge", rows_purged=total, jobs_purged=jobs, retention_days=days)
    return total


_PURGE_SEEN = text(
    "SELECT deleted, job_id, last_key FROM landing.purge_full_compare_seen(:batch, :job_id, :after_key)"
)


async def purge_full_compare_seen(engine: AsyncEngine, batch: int, actor: str = "scheduler") -> int:
    """Delete the seen keys of finished full_compare runs (state 'done', or the job succeeded, failed
    or was cancelled; a queued, running or paused job keeps them), one transaction per call. A call
    returns ``(deleted, job_id, last_key)``: while ``last_key`` is set the job has more keys (pass
    ``job_id`` and ``last_key`` back); a returned ``job_id`` of NULL means nothing is due."""
    total = 0
    job_id: int | None = None
    after_key: str | None = None
    while True:
        async with transaction(engine, actor) as conn:
            row = (
                await conn.execute(
                    _PURGE_SEEN, {"batch": batch, "job_id": job_id, "after_key": after_key}
                )
            ).one()
        deleted, got_job, last_key = int(row[0]), row[1], row[2]
        if got_job is None:
            if job_id is None:
                break  # nothing is due
            # The previous batch took the job's last keys exactly: the job is done (the function
            # finds no keys left and names no job). Start over from no job for the next one.
            job_id, after_key = None, None
            continue
        total += deleted
        job_id, after_key = (got_job, last_key) if last_key is not None else (None, None)
    log.info("full_compare_seen_purge", rows_purged=total)
    return total


_PURGE_PAIRS = text(
    "SELECT deleted, parity_id, last_key FROM landing.purge_parity_pairs(:batch, :parity_id, :after_key)"
)


async def purge_parity_pairs(engine: AsyncEngine, batch: int, actor: str = "scheduler") -> int:
    """Delete the scratch key pairs of ended parity runs (completed or failed; a running run keeps
    them), one transaction per call of ``landing.purge_parity_pairs``, with the same calling contract
    as :func:`purge_full_compare_seen`. The worker clears a run's pairs right after the run; this
    sweeps what it left (a run closed by a reclaim or a cancel of a queued job, or a failed clear)."""
    total = 0
    parity_id: int | None = None
    after_key: str | None = None
    while True:
        async with transaction(engine, actor) as conn:
            row = (
                await conn.execute(
                    _PURGE_PAIRS, {"batch": batch, "parity_id": parity_id, "after_key": after_key}
                )
            ).one()
        deleted, got_run, last_key = int(row[0]), row[1], row[2]
        if got_run is None:
            if parity_id is None:
                break  # nothing is due
            parity_id, after_key = None, None  # the named run had nothing left: next run
            continue
        total += deleted
        parity_id, after_key = (got_run, last_key) if last_key is not None else (None, None)
    log.info("parity_pairs_purge", rows_purged=total)
    return total


LATE_CHECK_TIMEOUT_S = (
    30.0  # the whole late-feed read; a timeout is a failed check, not a failed tick
)


class LateWatch:
    """The scheduler process's memory of the late-feed check: the feeds in ``landing.v_late_feed``
    at the last successful read (``known``: key -> health state) and when a check last started."""

    def __init__(self) -> None:
        self.known: dict[tuple[str, str], str] = {}
        self.last_run: float | None = None  # monotonic seconds: a clock step cannot silence it


async def _health_of(engine: AsyncEngine) -> dict[tuple[str, str], str]:
    async with transaction(engine, "scheduler") as conn:
        return {(r.source_system, r.entity): r.health for r in await list_feed_health(conn)}


async def report_late_feeds(engine: AsyncEngine, late: dict[tuple[str, str], str]) -> None:
    """Log the feeds that entered or left ``landing.v_late_feed`` since the previous call.

    ``late`` maps ``(source_system, entity)`` to its health state and is the caller's memory (one
    per scheduler process): a feed that is in the view and not in ``late`` is logged once as
    ``feed_late`` (ERROR; also for feeds already late when the process started). One that is in
    ``late`` and no longer in the view has its current health read: ``feed_recovered`` (INFO) only
    when it is ``healthy``, otherwise ``feed_left_late`` (INFO) with the new ``state`` (``unknown``
    when it cannot be read: a paused, disabled or retired feed is not recovered). A change of state
    inside the view is not a transition. Only codes and durations are logged, nothing from the
    source. The whole read has its own timeout; a failure or timeout is logged and leaves ``late``
    as it was: it never raises (except a cancel)."""
    try:
        async with asyncio.timeout(LATE_CHECK_TIMEOUT_S):
            async with transaction(engine, "scheduler") as conn:
                rows = await list_late_feeds(conn)
            now_late = {(r.source_system, r.entity): r for r in rows}
            left = [key for key in late if key not in now_late]
            health: dict[tuple[str, str], str] | None = None
            if left:
                try:
                    health = await _health_of(engine)
                except Exception as exc:
                    health = None  # the departed feeds are reported with state unknown
                    log.warning(
                        "feed_late_check_failed",
                        check="health_reread",
                        **error_fields(exc, error_code=ERR_LATE_CHECK_FAILED),
                    )
    except Exception as exc:
        log.warning("feed_late_check_failed", **error_fields(exc, error_code=ERR_LATE_CHECK_FAILED))
        return
    for key, row in now_late.items():
        if key not in late:
            log.error(
                "feed_late",
                source_system=row.source_system,
                entity=row.entity,
                state=row.health,
                overdue_s=round(row.overdue_by.total_seconds()) if row.overdue_by else None,
                error_code=ERR_FEED_LATE,
            )
    for source_system, entity in left:
        state = health.get((source_system, entity)) if health is not None else None
        if state == "healthy":
            log.info(
                "feed_recovered",
                source_system=source_system,
                entity=entity,
                last_state=late[(source_system, entity)],
            )
        else:
            log.info(
                "feed_left_late",
                source_system=source_system,
                entity=entity,
                state=state or "unknown",
                last_state=late[(source_system, entity)],
            )
    late.clear()
    late.update({key: row.health for key, row in now_late.items()})


async def maybe_report_late_feeds(
    engine: AsyncEngine, settings: Settings, watch: LateWatch, now: float
) -> None:
    """Run :func:`report_late_feeds` when ``ingest_late_check_interval_s`` has passed since the last
    check (always at the first call; 0 disables it). ``now`` is monotonic seconds. The clock starts
    when a check starts, so a failed one waits a full interval too. Any error, in the read or after
    it, is logged as ``feed_late_check_failed`` and swallowed (a cancel still propagates): a
    monitoring check never stops the scheduler."""
    interval = settings.ingest_late_check_interval_s
    if interval <= 0:
        return
    if watch.last_run is not None and now - watch.last_run < interval:
        return
    watch.last_run = now
    try:
        await report_late_feeds(engine, watch.known)
    except Exception as exc:
        log.warning("feed_late_check_failed", **error_fields(exc, error_code=ERR_LATE_CHECK_FAILED))


async def tick(
    engine: AsyncEngine,
    settings: Settings,
    now: datetime | None = None,
    held: set[tuple[str, str]] | None = None,
) -> int:
    """One scheduling pass. Returns the number of jobs enqueued.

    ``held`` is the loop's set of feeds that were inside the retry hold-off on the previous tick:
    one ``feed_held_off`` event (``hold_s``: the whole hold, ``remaining_s``: what is left of it on
    the database clock) is logged for each feed that enters the hold (not on every tick),
    and the set is replaced with this tick's held feeds. The ``scheduler_tick`` event counts them
    as ``held_off`` (feeds with a loader that would be due but for the hold-off)."""
    now = now or datetime.now(UTC)
    started = time.monotonic()
    with_loader = {(c.source_system, c.entity) for c in all_loaders()}
    base, cap = settings.ingest_retry_base_s, settings.ingest_retry_max_s
    created = 0
    now_held: dict[tuple[str, str], FeedState] = {}
    async with transaction(engine, "scheduler") as conn:
        store = JobStore(conn)
        states = await store.feed_states()
        for feed in states:
            key = (feed.source_system, feed.entity)
            if key not in with_loader:
                continue
            if not is_due(feed, now, base, cap):
                if is_due_ignoring_hold(feed, now) and held_off_s(feed, base, cap) > 0.0:
                    now_held[key] = feed
                continue
            try:
                result = await store.enqueue(
                    kind="scheduled",
                    source_system_id=feed.source_system_id,
                    entity=feed.entity,
                    requested_by="scheduler",
                    priority=PRIORITY["scheduled"],
                    max_attempts=settings.ingest_max_attempts,
                    lock_tries=1,  # a locked feed costs one 500 ms try: the next tick retries it
                )
            except JobBusyError:
                # Its queued row is locked (a claim, another start); the next tick retries. The
                # savepoint inside enqueue keeps the tick's transaction usable.
                log.warning(
                    "feed_enqueue_busy", source_system=feed.source_system, entity=feed.entity
                )
                continue
            created += int(result.created)
    previous = held if held is not None else set()
    for key, feed in now_held.items():
        if key not in previous:
            log.info(
                "feed_held_off",
                source_system=feed.source_system,
                entity=feed.entity,
                hold_s=retry_hold_s(feed, base, cap),
                remaining_s=round(held_off_s(feed, base, cap), 1),
                last_status=feed.recent_job_statuses[0] if feed.recent_job_statuses else None,
            )
    if held is not None:
        held.clear()
        held.update(now_held)
    log.info(
        "scheduler_tick",
        feeds=len(states),
        enqueued=created,
        held_off=len(now_held),
        duration_ms=round((time.monotonic() - started) * 1000),
    )
    return created


async def run_scheduler(
    engine: AsyncEngine,
    settings: Settings,
    *,
    once: bool = False,
    stop: asyncio.Event | None = None,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> None:
    """Tick every ``ingest_scheduler_tick_s``; run the daily maintenance (purges) once per UTC day,
    as a task of its own so ticks keep running while it works.

    The tick and the maintenance task fail independently: a database blip in one is logged and
    retried on the next pass (a failed purge is not recorded as done, so it is retried too).
    With ``once`` the first error is re-raised after both have been attempted.
    """
    stop = stop or asyncio.Event()
    instance = f"{socket.gethostname()}:{os.getpid()}"
    started = time.monotonic()
    log.info(
        "scheduler_started",
        instance=instance,
        once=once,
        tick_s=settings.ingest_scheduler_tick_s,
    )
    reason = "error"
    try:
        await _scheduler_loop(engine, settings, once, stop, clock)
        reason = "stop" if stop.is_set() else "once"
    except asyncio.CancelledError:
        reason = "cancelled"
        raise
    finally:
        log.info(
            "scheduler_stopped",
            instance=instance,
            reason=reason,
            duration_ms=round((time.monotonic() - started) * 1000),
        )


async def run_maintenance(engine: AsyncEngine, settings: Settings) -> Exception | None:
    """The daily purges (shadow hashes, full_compare seen keys, parity scratch pairs), one after the
    other. Each fails on its own: the error is logged and the first one is RETURNED (not raised), so
    the caller knows the run is not complete and tries again; cancellation propagates."""
    first: Exception | None = None

    async def shadow() -> int:
        return await purge_shadow(engine, settings.shadow_retention_days)

    async def seen() -> int:
        return await purge_full_compare_seen(engine, PURGE_BATCH)

    async def pairs() -> int:
        return await purge_parity_pairs(engine, PURGE_BATCH)

    for name, task in (("shadow", shadow), ("full_compare_seen", seen), ("parity_pair", pairs)):
        try:
            await task()
        except Exception as exc:  # each purge fails on its own; retried next pass
            log.error(
                "scheduler_maintenance_failed",
                task=name,
                **error_fields(exc, error_code=ERR_MAINTENANCE_FAILED),
                exc_info=exc,
            )
            first = first or exc
    return first


async def _run_until_stop[T](
    coro: Coroutine[Any, Any, T], stop: asyncio.Event, grace_s: float, recancel_s: float
) -> tuple[asyncio.Task[T], bool]:
    """Run ``coro`` as a task and return ``(task, stopped)``, the task finished. When ``stop`` is set
    first it is given ``grace_s`` seconds to finish, then cancelled (and awaited, cancelled again
    each ``recancel_s``): ``stopped`` is then True, whatever the task ended with. A task that
    finished is returned as it is (``stopped`` False), whatever ``stop`` says; its own
    ``cancelled()`` is then not ours. If the caller is cancelled, the task is cancelled and
    awaited too."""
    task = asyncio.ensure_future(coro)
    stopper = asyncio.ensure_future(stop.wait())
    stopped = False
    try:
        await asyncio.wait({task, stopper}, return_when=asyncio.FIRST_COMPLETED)
        if not task.done() and grace_s > 0:
            await asyncio.wait({task}, timeout=grace_s)
        stopped = not task.done()  # only stop ends the first wait: the grace ran out
    finally:
        stopper.cancel()
        # Also a task that is done: its exception is retrieved (a caller cancelled in the very pass
        # the task failed would leave it for asyncio to log, raw message included).
        await cancel_and_wait([task], recancel_s)
    return task, stopped


def _tick_bound_s(settings: Settings) -> float:
    """A tick is a handful of round trips per due feed (more behind a slow pooler), and may wait
    behind another start's uncommitted insert: a lease, but at least a minute, bounds it (a hung one is a failed tick). The driver's own cancel and drain (about 10 s
    on a dead connection) come on top."""
    return float(max(60, settings.ingest_lease_s))


async def _bounded_tick(
    engine: AsyncEngine, settings: Settings, now: datetime, held: set[tuple[str, str]]
) -> int:
    """``tick`` cut off after ``_tick_bound_s``: a connection that went dead without an error would
    otherwise stop all scheduling for ever (the next tick runs after the failure is logged)."""
    async with asyncio.timeout(_tick_bound_s(settings)):
        return await tick(engine, settings, now, held)


async def _scheduler_loop(
    engine: AsyncEngine,
    settings: Settings,
    once: bool,
    stop: asyncio.Event,
    clock: Callable[[], datetime],
) -> None:
    """Ticks never wait for maintenance: the purges (tens of millions of rows in batches) run as
    their own task, one at a time, and are cancelled cleanly when the scheduler stops. With ``once``
    the maintenance, when due, runs inline so its error can be raised, and is not started once
    ``stop`` is set. A tick (or inline maintenance) that is still running when ``stop`` is set gets
    ``ingest_shutdown_grace_s`` (maintenance none) and is then cancelled, and cancelled again each
    ``ingest_lease_s`` while it is not done, so a hung database call delays stopping by at most the
    grace plus the leases it swallows. Only a task cancelled for stop counts as stopped (whatever
    it ends with, no error is logged and no maintenance starts); any other cancel propagates."""
    last_maintenance: datetime | None = None
    maintenance_started = clock()  # when the run in flight began (recorded only if it succeeds)
    held: set[tuple[str, str]] = set()  # feeds in the retry hold-off as of the last tick
    watch = LateWatch()  # the late-feed check's memory and cadence
    maintenance: asyncio.Task[Exception | None] | None = None
    try:
        while not stop.is_set():
            error: Exception | None = None
            tick_task, stopped = await _run_until_stop(
                _bounded_tick(engine, settings, clock(), held),
                stop,
                settings.ingest_shutdown_grace_s,
                settings.ingest_lease_s,
            )
            if stopped:
                # We cancelled it for stop (its exception is retrieved): not an error, whatever it
                # ended with, and no maintenance after it.
                return
            if tick_task.cancelled():
                tick_task.result()  # not ours: a stray cancel propagates
            exc = tick_task.exception()
            if exc is not None:
                if not isinstance(exc, Exception):
                    raise exc
                # keep ticking through a database blip
                log.error(
                    "scheduler_tick_failed",
                    **error_fields(exc, error_code=ERR_TICK_FAILED),
                    exc_info=exc,
                )
                error = exc
            if not stop.is_set():
                # on its own cadence and timeout, outside the tick's: it can never fail a tick
                report, stopped = await _run_until_stop(
                    maybe_report_late_feeds(engine, settings, watch, time.monotonic()),
                    stop,
                    0.0,
                    settings.ingest_lease_s,
                )
                if stopped:
                    return
                report.result()  # a stray cancel propagates
            if maintenance is not None and maintenance.done():
                failed = maintenance.result()  # run_maintenance returns its error, never raises
                maintenance = None
                if failed is None:
                    # The run's START time, not its end: a run that takes hours must not push the
                    # next one back by that long. A failed run is not recorded: retried next pass.
                    last_maintenance = maintenance_started
            if maintenance is None and maintenance_due(last_maintenance, clock()):
                if once:
                    if not stop.is_set():
                        maintenance_started = clock()
                        run, stopped = await _run_until_stop(
                            run_maintenance(engine, settings), stop, 0.0, settings.ingest_lease_s
                        )
                        if not stopped:
                            failed = run.result()  # a stray cancel propagates
                            if failed is None:
                                last_maintenance = maintenance_started
                            error = error or failed
                elif not stop.is_set():
                    maintenance_started = clock()
                    maintenance = asyncio.create_task(run_maintenance(engine, settings))
            if once:
                if error is not None:
                    raise error
                return
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.ingest_scheduler_tick_s)
    finally:
        if maintenance is not None:
            # a batch in flight rolls back; the next run starts over
            await cancel_and_wait([maintenance], settings.ingest_lease_s)
