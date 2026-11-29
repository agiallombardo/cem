"""Scheduler: each tick enqueues a 'scheduled' job for every feed that is due.

Selection is the pure :func:`cem.ingestion.scheduling.due_feeds`. The database enforces one active
live job per feed (unique partial index), so two schedulers (or a manual start racing a tick)
cannot double-enqueue. Only feeds with a registered loader are scheduled.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import time
from collections.abc import Callable
from datetime import UTC, datetime

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.config import Settings
from cem.db.transaction import transaction
from cem.ingestion.jobs import JobStore
from cem.ingestion.registry import all_loaders
from cem.ingestion.scheduling import due_feeds, maintenance_due
from cem.ingestion.service import PRIORITY
from cem.logging import error_fields

log = structlog.get_logger(__name__)

ERR_TICK_FAILED = "scheduler_tick_failed"
ERR_MAINTENANCE_FAILED = "scheduler_maintenance_failed"

_PURGE = text(
    "SELECT deleted, job_id, last_key FROM landing.purge_shadow_records("
    "make_interval(days => :d), :batch, :job_id, :after_key)"
)


async def purge_shadow(engine: AsyncEngine, days: int, batch: int, actor: str = "scheduler") -> int:
    """Delete shadow hashes older than ``days`` (the database refuses < 30), in batches: one
    transaction per call of ``landing.purge_shadow_records``.

    A call deletes at most ``batch`` rows of ONE job and returns ``(deleted, job_id, last_key)``.
    While ``last_key`` is set the job has more rows: pass ``job_id`` and ``last_key`` back. When it is
    NULL the job is done (and stamped); the next call starts from no job, so the database picks the
    next due one. A returned ``job_id`` of NULL means nothing is due. ``actor`` is recorded as the
    transaction's actor (the scheduler, or ``cli/<person>`` for a manual purge).
    """
    total = 0
    job_id: int | None = None
    after_key: str | None = None
    while True:
        async with transaction(engine, actor) as conn:
            row = (
                await conn.execute(
                    _PURGE, {"d": days, "batch": batch, "job_id": job_id, "after_key": after_key}
                )
            ).one()
        deleted, got_job, last_key = int(row[0]), row[1], row[2]
        if got_job is None:
            break
        total += deleted
        job_id, after_key = (got_job, last_key) if last_key is not None else (None, None)
    log.info("shadow_purge", rows_purged=total, retention_days=days)
    return total


_PURGE_SEEN = text(
    "SELECT deleted, job_id, last_key FROM landing.purge_full_compare_seen(:batch, :job_id, :after_key)"
)


async def purge_full_compare_seen(engine: AsyncEngine, batch: int, actor: str = "scheduler") -> int:
    """Delete the seen keys of finished full_compare runs (state 'done', or the job succeeded, failed
    or was cancelled; a queued, running or paused job keeps them), one transaction per call, with the
    same calling contract as :func:`purge_shadow`."""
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


async def tick(engine: AsyncEngine, settings: Settings, now: datetime | None = None) -> int:
    """One scheduling pass. Returns the number of jobs enqueued."""
    now = now or datetime.now(UTC)
    started = time.monotonic()
    with_loader = {(c.source_system, c.entity) for c in all_loaders()}
    created = 0
    async with transaction(engine, "scheduler") as conn:
        store = JobStore(conn)
        states = await store.feed_states()
        for feed in due_feeds(states, now):
            if (feed.source_system, feed.entity) not in with_loader:
                continue
            result = await store.enqueue(
                kind="scheduled",
                source_system_id=feed.source_system_id,
                entity=feed.entity,
                requested_by="scheduler",
                priority=PRIORITY["scheduled"],
                max_attempts=settings.ingest_max_attempts,
            )
            created += int(result.created)
    log.info(
        "scheduler_tick",
        feeds=len(states),
        enqueued=created,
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
    """Tick every ``ingest_scheduler_tick_s``; run the shadow purge once per UTC day.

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


async def _scheduler_loop(
    engine: AsyncEngine,
    settings: Settings,
    once: bool,
    stop: asyncio.Event,
    clock: Callable[[], datetime],
) -> None:
    last_maintenance: datetime | None = None
    while not stop.is_set():
        error: Exception | None = None
        try:
            await tick(engine, settings, clock())
        except Exception as exc:  # keep ticking through a database blip
            log.error(
                "scheduler_tick_failed",
                **error_fields(exc, error_code=ERR_TICK_FAILED),
                exc_info=exc,
            )
            error = exc
        if maintenance_due(last_maintenance, clock()):
            maintenance_ok = True

            async def shadow() -> int:
                return await purge_shadow(
                    engine, settings.shadow_retention_days, settings.shadow_purge_batch
                )

            async def seen() -> int:
                return await purge_full_compare_seen(engine, settings.shadow_purge_batch)

            for name, task in (("shadow", shadow), ("full_compare_seen", seen)):
                try:
                    await task()
                except Exception as exc:  # each purge fails on its own; retried next pass
                    log.error(
                        "scheduler_maintenance_failed",
                        task=name,
                        **error_fields(exc, error_code=ERR_MAINTENANCE_FAILED),
                        exc_info=exc,
                    )
                    error = error or exc
                    maintenance_ok = False
            if maintenance_ok:
                last_maintenance = clock()
        if once:
            if error is not None:
                raise error
            return
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=settings.ingest_scheduler_tick_s)
