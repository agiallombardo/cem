"""``JobStore.enqueue`` probes without a lock: a start never waits behind a worker's page.

A worker's gate holds ``FOR NO KEY UPDATE`` on its job row for a whole unit. A start that only needs
to be told "already running" (or "conflicts") must not queue behind it; only a merge into a QUEUED
row takes the lock, bounded, and a row that stays locked is ``job_busy``."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction
from cem.ingestion import jobs
from cem.ingestion.errors import ConflictingActiveJobError, JobBusyError
from cem.ingestion.jobs import EnqueueResult, JobStore
from tests.integration.conftest import Feed, register_feed

# quiet_queue: _claim takes from the global queue, so jobs another file left queued must not be
# claimed first (the tests here assert on their own job only).
pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("quiet_queue")]


async def _enqueue(
    engine: AsyncEngine, feed: Feed, kind: str = "manual", **kw: object
) -> EnqueueResult:
    async with transaction(engine, "test") as conn:
        return await JobStore(conn).enqueue(
            kind=kind,
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="test",
            **kw,  # type: ignore[arg-type]
        )


async def _claim(engine: AsyncEngine) -> None:
    async with transaction(engine, "worker:w1") as conn:
        await JobStore(conn).claim("w1", 300, 10)


@asynccontextmanager
async def _held(engine: AsyncEngine, job_id: int) -> AsyncIterator[asyncio.Event]:
    """Another transaction holds the job's row lock, as a worker's gate does for a whole unit,
    until the event is set (or the block ends)."""
    locked, release = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        async with transaction(engine, "worker:w1") as conn:
            await conn.execute(
                text("SELECT job_id FROM landing.ingest_job WHERE job_id = :j FOR NO KEY UPDATE"),
                {"j": job_id},
            )
            locked.set()
            await release.wait()

    task = asyncio.create_task(hold())
    await locked.wait()
    try:
        yield release
    finally:
        release.set()
        await task


async def test_a_held_gate_does_not_delay_a_coalescing_start(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed)
    await _claim(engine)  # running
    async with _held(engine, first.job_id):
        started = time.monotonic()
        again = await asyncio.wait_for(_enqueue(engine, feed), timeout=5)
        assert (again.job_id, again.created, again.coalesced, again.status) == (
            first.job_id,
            False,
            True,
            "running",
        )
        # a different request is refused from the snapshot too, not after the lock
        with pytest.raises(ConflictingActiveJobError):
            await asyncio.wait_for(_enqueue(engine, feed, start_watermark="w9"), timeout=5)
        assert time.monotonic() - started < 2


async def test_a_held_paused_job_answers_existing_without_the_lock(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed)
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text("UPDATE landing.ingest_job SET status = 'paused' WHERE job_id = :j"),
            {"j": first.job_id},
        )
    async with _held(engine, first.job_id):
        again = await asyncio.wait_for(_enqueue(engine, feed), timeout=5)
    assert (again.job_id, again.created, again.coalesced, again.status) == (
        first.job_id,
        False,
        True,
        "paused",
    )


async def test_a_merge_waits_for_a_briefly_held_queued_row_then_merges(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(jobs, "ENQUEUE_LOCK_TIMEOUT", "400ms")
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed, priority=10)

    async with _held(engine, first.job_id) as release:
        asyncio.get_running_loop().call_later(0.15, release.set)
        merged = await _enqueue(engine, feed, priority=90)
    assert (merged.job_id, merged.created, merged.coalesced) == (first.job_id, False, True)
    assert "priority" in merged.merged_fields


async def test_a_queued_row_that_stays_locked_is_job_busy_within_a_bound(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(jobs, "ENQUEUE_LOCK_TIMEOUT", "100ms")
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed, priority=10)
    async with _held(engine, first.job_id):
        started = time.monotonic()
        with pytest.raises(JobBusyError):
            await asyncio.wait_for(_enqueue(engine, feed, priority=90), timeout=10)
        assert time.monotonic() - started < 3
    # the refused start changed nothing
    async with transaction(engine, "test") as conn:
        priority = (
            await conn.execute(
                text("SELECT priority FROM landing.ingest_job WHERE job_id = :j"),
                {"j": first.job_id},
            )
        ).scalar_one()
    assert priority == 10


async def test_a_busy_row_that_moved_on_is_answered_on_the_next_probe(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The merge's lock times out while the row is held; when the holder commits it as running (a
    claim), the re-probe answers ``existing`` from the snapshot."""
    monkeypatch.setattr(jobs, "ENQUEUE_LOCK_TIMEOUT", "100ms")
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed)
    locked, release = asyncio.Event(), asyncio.Event()

    async def claimer() -> None:
        async with transaction(engine, "worker:w1") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET status = 'running', lease_owner = 'w1', "
                    "lease_until = now() + interval '5 min' WHERE job_id = :j"
                ),
                {"j": first.job_id},
            )
            locked.set()
            await release.wait()

    task = asyncio.create_task(claimer())
    await locked.wait()
    asyncio.get_running_loop().call_later(0.25, release.set)
    result = await asyncio.wait_for(_enqueue(engine, feed), timeout=10)
    await task
    assert (result.job_id, result.created, result.coalesced, result.status) == (
        first.job_id,
        False,
        True,
        "running",
    )


async def test_the_lock_timeout_is_restored_for_the_rest_of_the_transaction(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    await _enqueue(engine, feed)
    async with transaction(engine, "test") as conn:
        await conn.execute(text("SELECT set_config('lock_timeout', '7s', true)"))
        await JobStore(conn).enqueue(
            kind="manual",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="test",
            priority=99,
        )
        assert (
            await conn.execute(text("SELECT current_setting('lock_timeout')"))
        ).scalar_one() == "7s"


async def test_eight_concurrent_starts_make_one_job_and_seven_coalesce(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    results = await asyncio.gather(*(_enqueue(engine, feed, priority=10 + i) for i in range(8)))
    assert sum(r.created for r in results) == 1
    assert sum(r.coalesced for r in results) == 7
    assert len({r.job_id for r in results}) == 1
    async with transaction(engine, "test") as conn:
        count = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM landing.ingest_job WHERE source_system_id = :s "
                    "AND entity = :e AND status IN ('queued','running','paused')"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )
        ).scalar_one()
    assert count == 1


async def test_a_lost_insert_race_falls_back_to_the_unique_index_and_reprobes(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first probe sees an empty lane although a row exists (a concurrent insert it did not
    see): the INSERT hits the partial unique index (DO NOTHING) and the next probe finds the row."""
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed)
    real = jobs._active_jobs
    calls = 0

    def blind_once(rows: object) -> list[jobs.ActiveJob]:
        nonlocal calls
        calls += 1
        return [] if calls == 1 else real(rows)  # type: ignore[arg-type]

    monkeypatch.setattr(jobs, "_active_jobs", blind_once)
    again = await _enqueue(engine, feed)
    assert (again.job_id, again.created, again.coalesced) == (first.job_id, False, True)
    assert calls >= 2


async def test_a_start_behind_another_transactions_uncommitted_insert_waits_and_coalesces(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scheduler tick keeps each feed's insert uncommitted until it ends. A start in the same
    lane is not bounded by the merge lock timeout: it waits for that transaction and, when it
    commits, coalesces into its job (no job_busy)."""
    monkeypatch.setattr(jobs, "ENQUEUE_LOCK_TIMEOUT", "100ms")
    feed = await register_feed(engine)
    inserted, release = asyncio.Event(), asyncio.Event()
    holder_result: list[EnqueueResult] = []

    async def hold() -> None:
        async with transaction(engine, "scheduler") as conn:
            store = JobStore(conn)
            holder_result.append(
                await store.enqueue(
                    kind="scheduled",
                    source_system_id=feed.source_system_id,
                    entity=feed.entity,
                    requested_by="scheduler",
                )
            )
            inserted.set()
            await release.wait()

    holder = asyncio.create_task(hold())
    try:
        await asyncio.wait_for(inserted.wait(), timeout=10)
        asyncio.get_running_loop().call_later(0.6, release.set)  # longer than the merge timeout
        started = time.monotonic()
        result = await asyncio.wait_for(_enqueue(engine, feed), timeout=10)
        assert time.monotonic() - started >= 0.5  # it waited for the other transaction
    finally:
        release.set()
        await holder
    expected = (holder_result[0].job_id, False, True)
    assert (result.job_id, result.created, result.coalesced) == expected
