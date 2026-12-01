"""The real ``scheduler.tick`` against PostgreSQL: a feed whose insert waits behind another
transaction never costs the tick's other feeds, and two ticks never fail each other."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.config import Settings
from cem.db.transaction import transaction
from cem.ingestion import scheduler
from cem.ingestion.jobs import JobStore
from cem.ingestion.scheduling import FeedState
from tests.integration.conftest import Feed, register_feed

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("quiet_queue")]


def _settings() -> Settings:
    return Settings(_env_file=None)  # type: ignore[call-arg]


async def _feeds(engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, n: int) -> list[Feed]:
    feeds = [await register_feed(engine) for _ in range(n)]
    loaders = [SimpleNamespace(source_system=f.code, entity=f.entity) for f in feeds]
    monkeypatch.setattr(scheduler, "all_loaders", lambda: loaders)
    return feeds


async def _jobs_per_feed(engine: AsyncEngine, feeds: list[Feed]) -> list[int]:
    async with transaction(engine, "test") as conn:
        return [
            int(
                (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM landing.ingest_job "
                            "WHERE source_system_id = :s AND entity = :e"
                        ),
                        {"s": f.source_system_id, "e": f.entity},
                    )
                ).scalar_one()
            )
            for f in feeds
        ]


async def test_a_tick_keeps_its_other_feeds_when_one_insert_waits_behind_another_start(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    feeds = await _feeds(engine, monkeypatch, 3)
    held = feeds[1]
    inserted, release = asyncio.Event(), asyncio.Event()

    async def hold() -> None:  # another start: its insert stays uncommitted for a while
        async with transaction(engine, "api") as conn:
            await JobStore(conn).enqueue(
                kind="manual",
                source_system_id=held.source_system_id,
                entity=held.entity,
                requested_by="test",
            )
            inserted.set()
            await release.wait()

    holder = asyncio.create_task(hold())
    try:
        await asyncio.wait_for(inserted.wait(), timeout=10)
        asyncio.get_running_loop().call_later(0.8, release.set)
        created = await asyncio.wait_for(scheduler.tick(engine, _settings()), timeout=30)
    finally:
        release.set()
        await holder
    assert created == 2  # the held feed's job is the other start's, not the tick's
    assert await _jobs_per_feed(engine, feeds) == [1, 1, 1]


async def test_two_concurrent_ticks_one_enqueues_every_feed_and_the_other_returns_zero(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    feeds = await _feeds(engine, monkeypatch, 5)
    barrier = asyncio.Barrier(2)
    real = JobStore.feed_states

    async def both_read_first(self: JobStore) -> list[FeedState]:
        states = await real(self)
        await barrier.wait()  # neither tick enqueues before both have read the feeds as due
        return states

    monkeypatch.setattr(JobStore, "feed_states", both_read_first)
    results = await asyncio.wait_for(
        asyncio.gather(scheduler.tick(engine, _settings()), scheduler.tick(engine, _settings())),
        timeout=30,
    )
    assert sorted(results) == [0, 5]
    assert await _jobs_per_feed(engine, feeds) == [1] * 5


async def test_one_lock_timeout_is_busy_when_the_caller_allows_one_lock_try(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cem.ingestion import jobs
    from cem.ingestion.errors import JobBusyError

    monkeypatch.setattr(jobs, "ENQUEUE_LOCK_TIMEOUT", "100ms")
    (feed,) = await _feeds(engine, monkeypatch, 1)
    async with transaction(engine, "test") as conn:
        queued = await JobStore(conn).enqueue(
            kind="manual", source_system_id=feed.source_system_id, entity=feed.entity,
            requested_by="test",
        )  # fmt: skip
    locked, release = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        async with transaction(engine, "worker:w1") as conn:
            await conn.execute(
                text("SELECT 1 FROM landing.ingest_job WHERE job_id = :j FOR NO KEY UPDATE"),
                {"j": queued.job_id},
            )
            locked.set()
            await release.wait()

    holder = asyncio.create_task(hold())
    try:
        await locked.wait()
        async with transaction(engine, "scheduler") as conn:
            with pytest.raises(JobBusyError):
                await JobStore(conn).enqueue(
                    kind="scheduled", source_system_id=feed.source_system_id,
                    entity=feed.entity, requested_by="scheduler", priority=1, lock_tries=1,
                )  # fmt: skip
    finally:
        release.set()
        await holder


async def test_feed_states_come_in_a_fixed_order(engine: AsyncEngine) -> None:
    """Two ticks must visit the feeds in the same order (else their inserts can deadlock)."""
    code = await register_feed(engine, entity="zeta")
    await register_feed(engine, entity="alpha", code=code.code)  # same system, later id order
    await register_feed(engine)
    async with transaction(engine, "test") as conn:
        states = await JobStore(conn).feed_states()
    keys = [(f.source_system_id, f.entity) for f in states]
    assert keys == sorted(keys)
    assert len(keys) >= 3
