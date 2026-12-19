"""``cem ingest run`` runs as a ``manual`` job under a lease it owns: the lane's unique index and
the lease gate apply to it like to every other run (the 2026-12 review: a direct run beside a live
job could write an older version of a key over the job's newer one)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction
from cem.ingestion import registry
from cem.ingestion.base import Page, SourceRecord
from cem.ingestion.errors import ConflictingActiveJobError
from cem.ingestion.jobs import JobStore
from cem.ingestion.service import run_manual_job
from tests.integration.conftest import (
    Feed,
    ScriptedLoader,
    make_session,
    register_feed,
    scripted_loader,
)

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean_registry() -> Iterator[None]:
    before = dict(registry._REGISTRY)
    yield
    registry._REGISTRY.clear()
    registry._REGISTRY.update(before)


def _loader(feed: Feed, script) -> ScriptedLoader:  # type: ignore[no-untyped-def]
    loader = scripted_loader(feed, script)
    registry._REGISTRY[(feed.code, feed.entity)] = type(loader)
    return loader


async def _count(engine: AsyncEngine, sql: str, feed: Feed) -> int:
    async with transaction(engine, "test") as conn:
        return int(
            (
                await conn.execute(text(sql), {"s": feed.source_system_id, "e": feed.entity})
            ).scalar_one()
        )


_RECORDS = (
    "SELECT count(*) FROM landing.source_record_current WHERE source_system_id = :s AND entity = :e"
)
_JOBS = "SELECT count(*) FROM landing.ingest_job WHERE source_system_id = :s AND entity = :e"
_CURSORS = "SELECT count(*) FROM landing.source_cursor WHERE source_system_id = :s AND entity = :e"


async def test_a_run_alone_lands_rows_advances_the_cursor_and_ends_its_job(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    loader = _loader(feed, lambda ctx: Page([SourceRecord("a", {"v": 1})], watermark="wm-1"))

    result = await run_manual_job(engine, "cli/test", loader, make_session(), batch_size=2)

    assert result.status == "succeeded" and result.rows_changed == 1
    assert await _count(engine, _RECORDS, feed) == 1
    async with transaction(engine, "test") as conn:
        cursor = (
            await conn.execute(
                text(
                    "SELECT watermark FROM landing.source_cursor "
                    "WHERE source_system_id = :s AND entity = :e"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )
        ).scalar_one()
        job = (
            await conn.execute(
                text(
                    "SELECT kind, status, lease_owner, lease_until, requested_by "
                    "FROM landing.ingest_job WHERE source_system_id = :s AND entity = :e"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )
        ).one()
    assert cursor == "wm-1"
    assert tuple(job) == ("manual", "succeeded", None, None, "cli/test")


@pytest.mark.parametrize("claim", [True, False], ids=["running", "queued"])
async def test_a_run_is_refused_while_a_job_holds_the_lane_and_writes_nothing(
    engine: AsyncEngine, claim: bool
) -> None:
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        active_id = (
            await JobStore(conn).enqueue(
                kind="scheduled",
                source_system_id=feed.source_system_id,
                entity=feed.entity,
                requested_by="test",
            )
        ).job_id
    if claim:
        # Claim this very job by id: the queue-wide claim() takes the oldest due job of ONE source system, which on
        # the suite's shared database can be a job another test left queued.
        async with transaction(engine, "worker:t") as conn:
            assert await JobStore(conn).claim_job(active_id, "t", 300) is not None
    loader = _loader(feed, lambda ctx: Page([SourceRecord("a", {"v": 1})], watermark="wm-1"))

    with pytest.raises(ConflictingActiveJobError) as refused:
        await run_manual_job(engine, "cli/test", loader, make_session(), batch_size=2)

    assert refused.value.active_job_id == active_id
    assert str(active_id) in str(refused.value)
    assert loader.calls == []  # the source was never read
    assert await _count(engine, _RECORDS, feed) == 0
    assert await _count(engine, _CURSORS, feed) == 0
    assert await _count(engine, _JOBS, feed) == 1  # no job was added
    async with transaction(engine, "test") as conn:
        kind = (
            await conn.execute(
                text("SELECT kind FROM landing.ingest_job WHERE job_id = :j"), {"j": active_id}
            )
        ).scalar_one()
    assert kind == "scheduled"  # and the active job was not merged into


async def test_a_failed_run_ends_its_job_so_the_lane_is_free_again(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)

    def boom(ctx):  # type: ignore[no-untyped-def]
        raise OSError("source unreachable")  # retryable: the runner leaves the job running

    loader = _loader(feed, boom)
    result = await run_manual_job(engine, "cli/test", loader, make_session(), batch_size=2)
    assert result.status == "failed"
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT status, lease_owner FROM landing.ingest_job "
                    "WHERE source_system_id = :s AND entity = :e"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )
        ).one()
    assert tuple(row) == ("failed", None)

    ok = _loader(feed, lambda ctx: Page([SourceRecord("a", {"v": 1})], watermark="wm-1"))
    again = await run_manual_job(engine, "cli/test", ok, make_session(), batch_size=2)
    assert again.status == "succeeded"


# ---- fix round: concurrency, paused lane, lost lease, cancellation, permanent failure -------------


class _GatedLoader(ScriptedLoader):
    """Blocks in ``fetch_page`` until ``gate`` is set (``started`` says it got that far)."""

    gate: asyncio.Event
    started: asyncio.Event

    async def fetch_page(self, ctx):  # type: ignore[no-untyped-def]
        self.started.set()
        await self.gate.wait()
        return await super().fetch_page(ctx)


def _gated(feed: Feed, gate: asyncio.Event, started: asyncio.Event) -> _GatedLoader:
    cls = type(
        "Gated",
        (_GatedLoader,),
        {"source_system": feed.code, "entity": feed.entity, "gate": gate, "started": started},
    )
    registry._REGISTRY[(feed.code, feed.entity)] = cls
    return cls(lambda ctx: Page([SourceRecord("a", {"v": 1})], watermark="wm-1"))  # type: ignore[no-any-return]


async def _job_row(engine: AsyncEngine, feed: Feed) -> dict[str, object]:
    async with transaction(engine, "test") as conn:
        row = (
            (
                await conn.execute(
                    text(
                        "SELECT job_id, status, attempts, lease_owner FROM landing.ingest_job "
                        "WHERE source_system_id = :s AND entity = :e ORDER BY job_id DESC LIMIT 1"
                    ),
                    {"s": feed.source_system_id, "e": feed.entity},
                )
            )
            .mappings()
            .one()
        )
    return dict(row)


async def test_two_concurrent_runs_of_one_feed_exactly_one_succeeds(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    gate, started = asyncio.Event(), asyncio.Event()
    loader = _gated(feed, gate, started)
    other = _gated(feed, gate, started)
    tasks = [
        asyncio.ensure_future(run_manual_job(engine, "cli/test", ldr, make_session(), batch_size=2))
        for ldr in (loader, other)
    ]
    try:
        # the loser is refused at once; only then may the winner read its source. Bounded: if lane
        # exclusivity regressed, both would wait on the gate and this must fail, not hang.
        done_first, _ = await asyncio.wait(tasks, timeout=10, return_when=asyncio.FIRST_COMPLETED)
        assert done_first, "neither run finished: the loser was not refused"
        gate.set()
        results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 10)
    finally:
        gate.set()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    refused = [r for r in results if isinstance(r, ConflictingActiveJobError)]
    done = [r for r in results if not isinstance(r, BaseException)]
    assert len(refused) == 1 and len(done) == 1 and done[0].status == "succeeded"
    assert await _count(engine, _JOBS, feed) == 1
    assert await _count(engine, _RECORDS, feed) == 1
    assert len(loader.calls) + len(other.calls) == 1  # the loser never read the source


async def test_a_run_is_refused_while_the_lanes_job_is_paused(engine: AsyncEngine) -> None:
    from cem.ingestion.jobs import JobStore

    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        store = JobStore(conn)
        job_id = (
            await store.enqueue(
                kind="scheduled",
                source_system_id=feed.source_system_id,
                entity=feed.entity,
                requested_by="test",
            )
        ).job_id
        await store.control(job_id, "pause", "test")
    loader = _loader(feed, lambda ctx: Page([SourceRecord("a", {"v": 1})], watermark="wm-1"))
    with pytest.raises(ConflictingActiveJobError, match="paused") as refused:
        await run_manual_job(engine, "cli/test", loader, make_session(), batch_size=2)
    assert refused.value.active_job_id == job_id and "cem ingest resume" in str(refused.value)
    assert loader.calls == [] and await _count(engine, _RECORDS, feed) == 0


async def test_a_run_whose_lease_was_reclaimed_returns_lost_and_writes_nothing(
    engine: AsyncEngine,
) -> None:
    from cem.ingestion.jobs import JobStore

    feed = await register_feed(engine)
    gate, started = asyncio.Event(), asyncio.Event()
    loader = _gated(feed, gate, started)
    task = asyncio.ensure_future(
        run_manual_job(engine, "cli/test", loader, make_session(), batch_size=2)
    )
    try:
        await asyncio.wait_for(started.wait(), 10)
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET lease_until = now() - interval '1 second' "
                    "WHERE source_system_id = :s AND entity = :e"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )
            reclaimed = await JobStore(conn).reclaim_expired()
        assert (await _job_row(engine, feed))["job_id"] in reclaimed
        gate.set()
        result = await asyncio.wait_for(task, 10)
    finally:
        gate.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert result.status == "lost"
    assert await _count(engine, _RECORDS, feed) == 0
    assert await _count(engine, _CURSORS, feed) == 0
    assert (await _job_row(engine, feed))["status"] == "queued"  # another worker's now


async def test_cancelling_a_run_releases_its_job_and_stops_its_batch(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    gate, started = asyncio.Event(), asyncio.Event()
    loader = _gated(feed, gate, started)
    task = asyncio.ensure_future(
        run_manual_job(engine, "cli/test", loader, make_session(), batch_size=2)
    )
    try:
        await asyncio.wait_for(started.wait(), 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 10)
    finally:
        gate.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    row = await _job_row(engine, feed)
    assert (row["status"], row["attempts"], row["lease_owner"]) == ("queued", 0, None)
    async with transaction(engine, "test") as conn:
        batches = (
            (
                await conn.execute(
                    text(
                        "SELECT status FROM landing.load_batch "
                        "WHERE source_system_id = :s AND entity = :e"
                    ),
                    {"s": feed.source_system_id, "e": feed.entity},
                )
            )
            .scalars()
            .all()
        )
    assert batches == ["stopped"]
    assert await _count(engine, _RECORDS, feed) == 0


async def test_an_interrupted_run_whose_job_was_reclaimed_reports_it_is_not_ours(
    engine: AsyncEngine,
) -> None:
    from cem.ingestion.jobs import JobStore
    from cem.ingestion.service import ManualProgress

    feed = await register_feed(engine)
    gate, started = asyncio.Event(), asyncio.Event()
    loader = _gated(feed, gate, started)
    progress = ManualProgress()
    task = asyncio.ensure_future(
        run_manual_job(engine, "cli/test", loader, make_session(), batch_size=2, progress=progress)
    )
    try:
        await asyncio.wait_for(started.wait(), 10)
        async with transaction(engine, "test") as conn:  # a worker reclaims it (heartbeat is 30 s)
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET lease_until = now() - interval '1 second' "
                    "WHERE source_system_id = :s AND entity = :e"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )
            mine = (await _job_row(engine, feed))["job_id"]
            assert mine in await JobStore(conn).reclaim_expired()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 10)
    finally:
        gate.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert progress.job_id is not None
    assert (progress.released, progress.not_ours) == (False, True)


async def test_a_permanent_failure_ends_the_job_failed_after_one_attempt(
    engine: AsyncEngine,
) -> None:
    class Permanent(Exception):
        retryable = False

    def boom(ctx):  # type: ignore[no-untyped-def]
        raise Permanent("bad credentials")

    feed = await register_feed(engine)
    loader = _loader(feed, boom)
    result = await run_manual_job(engine, "cli/test", loader, make_session(), batch_size=2)
    assert result.status == "failed" and result.retryable is False
    row = await _job_row(engine, feed)
    assert (row["status"], row["attempts"], row["lease_owner"]) == ("failed", 1, None)
