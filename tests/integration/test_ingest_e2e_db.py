"""A page-based loader run end to end through the runner against PostgreSQL 17."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.config import Settings
from cem.db.transaction import transaction
from cem.ingestion import runner as runner_mod
from cem.ingestion.base import FetchContext, Page, SourceRecord
from cem.ingestion.jobs import JobStore
from cem.ingestion.runner import RunResult, prepare_row, run_job
from cem.ingestion.service import control_job
from cem.ingestion.store import JobRow, sql_unit_of_work
from cem.ingestion.worker import Worker, _JobOutcome
from tests.integration.conftest import (
    Feed,
    ScriptedLoader,
    make_session,
    pages_script,
    register_feed,
    scripted_loader,
)

pytestmark = pytest.mark.integration

ROLL_TX = 2  # the uow transaction (1-based) of a backfill run that rolls chunk 1 to chunk 2


async def _enqueue_and_claim(engine: AsyncEngine, feed: Feed, kind: str, **kw: Any) -> JobRow:
    async with transaction(engine, "test") as conn:
        r = await JobStore(conn).enqueue(
            kind=kind,
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="test",
            **kw,
        )
    return await _claim_job(engine, r.job_id)


async def _claim_job(engine: AsyncEngine, job_id: int) -> JobRow:
    async with transaction(engine, "worker:t") as conn:
        got = await JobStore(conn).claim("t", 300, 50)
    mine = [j for j in got if j.job_id == job_id]
    assert mine, f"job {job_id} was not claimed"
    return mine[0]


async def _run(engine: AsyncEngine, loader: ScriptedLoader, job: JobRow) -> RunResult:
    return await run_job(loader, job, sql_unit_of_work(engine), make_session(), batch_size=2)


async def _rows(engine: AsyncEngine, sql: str, **params: object) -> list[tuple[Any, ...]]:
    async with transaction(engine, "test") as conn:
        return [tuple(r) for r in (await conn.execute(text(sql), params)).all()]


async def _job(engine: AsyncEngine, job_id: int) -> dict[str, Any]:
    async with transaction(engine, "test") as conn:
        row = (
            (
                await conn.execute(
                    text("SELECT * FROM landing.ingest_job WHERE job_id = :j"), {"j": job_id}
                )
            )
            .mappings()
            .one()
        )
    return dict(row)


async def _cursor(engine: AsyncEngine, feed: Feed) -> str | None:
    rows = await _rows(
        engine,
        "SELECT watermark FROM landing.source_cursor WHERE source_system_id = :s AND entity = :e",
        s=feed.source_system_id,
        e=feed.entity,
    )
    return str(rows[0][0]) if rows else None


def _records(prefix: str, n: int, v: int = 1) -> list[SourceRecord]:
    return [SourceRecord(f"{prefix}{i}", {"v": v, "i": i}) for i in range(n)]


def _hook_after_first_fetch(loader: ScriptedLoader, action: Any) -> None:
    """Run ``action()`` once, right after the first page is fetched and before it is written."""
    original = loader.fetch_page
    done: list[bool] = []

    async def wrapped(ctx: FetchContext) -> Page:
        page = await original(ctx)
        if not done:
            done.append(True)
            await action()
        return page

    loader.fetch_page = wrapped  # type: ignore[method-assign]


async def _control_log(engine: AsyncEngine, job_id: int) -> list[tuple[Any, ...]]:
    return await _rows(
        engine,
        "SELECT action, outcome, actor FROM landing.ingest_job_control WHERE job_id = :j "
        "ORDER BY control_id",
        j=job_id,
    )


async def _run_with_hook_after_tx(
    engine: AsyncEngine, loader: ScriptedLoader, job: JobRow, nth: int, action: Any
) -> RunResult:
    """Run the job; ``action()`` runs once, right after the ``nth`` transaction of the run commits."""
    inner = sql_unit_of_work(engine)
    count = {"n": 0}

    @asynccontextmanager
    async def uow(actor: str) -> Any:
        async with inner(actor) as store:
            yield store
        count["n"] += 1
        if count["n"] == nth:
            await action()

    return await run_job(loader, job, uow, make_session(), batch_size=2)


# ---- delta -----------------------------------------------------------------------------------------


async def test_delta_job_runs_three_pages_and_moves_the_cursor(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    pages = [
        Page(_records("a", 3), next_page_token="1", watermark="w1"),
        Page(_records("b", 3), next_page_token="2", watermark="w2"),
        Page(_records("c", 1), watermark="w3"),
    ]
    loader = scripted_loader(feed, pages_script(pages))
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    result = await _run(engine, loader, job)

    assert (result.status, result.rows_received, result.rows_changed, result.rows_rejected) == (
        "succeeded",
        7,
        7,
        0,
    )
    assert result.watermark_to == "w3"
    assert [c.page_token for c in loader.calls] == [None, "1", "2"]
    assert [c.progress_watermark for c in loader.calls] == [None, "w1", "w2"]
    assert await _cursor(engine, feed) == "w3"
    row = await _job(engine, job.job_id)
    assert (row["status"], row["lease_owner"], row["lease_until"]) == ("succeeded", None, None)
    assert row["finished_at"] is not None
    cp = await _rows(
        engine,
        "SELECT pages_done, rows_done, watermark FROM landing.ingest_checkpoint WHERE job_id = :j",
        j=job.job_id,
    )
    assert cp == [(3, 7, "w3")]
    batches = await _rows(
        engine,
        "SELECT b.status, b.load_kind, b.rows_received, b.rows_changed, b.watermark_to, jb.segment "
        "FROM landing.ingest_job_batch jb JOIN landing.load_batch b USING (load_batch_id) "
        "WHERE jb.job_id = :j",
        j=job.job_id,
    )
    assert batches == [("succeeded", "delta", 7, 7, "w3", 1)]

    # the next delta starts from the stored cursor and finds nothing new
    job2 = await _enqueue_and_claim(engine, feed, "scheduled")
    loader2 = scripted_loader(feed, lambda ctx: Page(_records("a", 3), watermark="w3"))
    r2 = await _run(engine, loader2, job2)
    assert (r2.status, r2.rows_changed) == ("succeeded", 0)
    assert loader2.calls[0].watermark == "w3"


async def test_manual_start_watermark_overrides_the_cursor(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "manual", start_watermark="from-here")
    loader = scripted_loader(feed, lambda ctx: Page([], watermark="end"))
    assert (await _run(engine, loader, job)).status == "succeeded"
    assert loader.calls[0].watermark == "from-here"
    assert await _cursor(engine, feed) == "end"


async def test_pause_between_pages_then_resume_continues_in_a_new_segment(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    pages = [
        Page(_records("a", 2), next_page_token="1", watermark="w1"),
        Page(_records("b", 2), watermark="w2"),
    ]
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(feed, pages_script(pages))

    async def ask_pause() -> None:
        await control_job(engine, "op", job.job_id, "pause")

    # the pause is asked while page 1 is in flight: the runner honours it right after page 1
    _hook_after_first_fetch(loader, ask_pause)
    first = await _run(engine, loader, job)
    assert (first.status, first.rows_received) == ("paused", 2)
    row = await _job(engine, job.job_id)
    assert (row["status"], row["control_request"], row["lease_owner"]) == ("paused", None, None)
    assert await _cursor(engine, feed) is None  # a paused delta never moves the cursor
    cp = await _rows(
        engine,
        "SELECT page_token, pages_done FROM landing.ingest_checkpoint WHERE job_id = :j",
        j=job.job_id,
    )
    assert cp == [("1", 1)]

    await control_job(engine, "op", job.job_id, "resume")
    resumed = await _claim_job(engine, job.job_id)
    assert resumed.attempts == 0  # a claim does not count an attempt
    loader2 = scripted_loader(feed, pages_script(pages))
    second = await _run(engine, loader2, resumed)
    assert (second.status, second.rows_received) == ("succeeded", 2)
    assert loader2.calls[0].page_token == "1"  # continued from the checkpoint
    assert await _cursor(engine, feed) == "w2"
    segs = await _rows(
        engine,
        "SELECT jb.segment, b.status, b.rows_received FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY 1",
        j=job.job_id,
    )
    assert segs == [(1, "stopped", 2), (2, "succeeded", 2)]  # a pause is not a success


async def test_cancel_request_stops_after_the_page_without_moving_the_cursor(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(
        feed, lambda ctx: Page(_records("a", 2), next_page_token="1", watermark="w1")
    )

    async def ask_cancel() -> None:
        await control_job(engine, "op", job.job_id, "cancel")

    _hook_after_first_fetch(loader, ask_cancel)
    result = await _run(engine, loader, job)
    assert result.status == "cancelled"
    row = await _job(engine, job.job_id)
    assert (row["status"], row["control_request"]) == ("cancelled", None)
    assert row["finished_at"] is not None
    assert await _cursor(engine, feed) is None
    assert len(loader.calls) == 1


async def test_a_job_whose_lease_was_reclaimed_stops_as_lost(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(
        feed, lambda ctx: Page(_records("a", 1), next_page_token="1", watermark="w1")
    )

    async def lose_lease() -> None:
        async with transaction(engine, "t") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET lease_until = now() - interval '1 minute' "
                    "WHERE job_id = :j"
                ),
                {"j": job.job_id},
            )
            await JobStore(conn).reclaim_expired()

    _hook_after_first_fetch(loader, lose_lease)
    result = await _run(engine, loader, job)
    assert result.status == "lost"
    row = await _job(engine, job.job_id)
    assert (row["status"], row["lease_owner"]) == ("queued", None)  # the reclaimer's to run
    assert await _cursor(engine, feed) is None
    batch = await _rows(
        engine,
        "SELECT status, error FROM landing.load_batch WHERE load_batch_id = :b",
        b=result.load_batch_id,
    )
    assert batch == [("failed", "worker lease expired")]
    # the page fetched by the stale worker was NOT written: no records, no checkpoint
    assert (result.rows_received, result.rows_changed) == (0, 0)
    sql = "SELECT count(*) FROM landing.source_record WHERE source_system_id = :s"
    assert await _rows(engine, sql, s=feed.source_system_id) == [(0,)]
    cps = "SELECT count(*) FROM landing.ingest_checkpoint WHERE job_id = :j"
    assert await _rows(engine, cps, j=job.job_id) == [(0,)]


# ---- backfill --------------------------------------------------------------------------------------


async def test_backfill_over_three_chunks_crashes_after_chunk_two_and_resumes(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    w_from = datetime(2025, 3, 1, tzinfo=UTC)
    w_to = datetime(2025, 3, 4, tzinfo=UTC)
    job = await _enqueue_and_claim(engine, feed, "backfill", window_from=w_from, window_to=w_to)
    crash = {"on": True}

    def script(ctx: FetchContext) -> Page:
        assert ctx.window_from is not None and ctx.window_to is not None
        if crash["on"] and ctx.window_from == datetime(2025, 3, 3, tzinfo=UTC):
            raise RuntimeError("source connection reset")
        day = ctx.window_from.strftime("%m%d")
        return Page([SourceRecord(f"d{day}-{i}", {"day": day, "i": i}) for i in range(3)])

    loader = scripted_loader(feed, script)
    first = await _run(engine, loader, job)
    assert (first.status, first.rows_received, first.rows_changed) == ("failed", 6, 6)
    assert [c.window_from.day for c in loader.calls if c.window_from] == [1, 2, 3]
    assert all(c.job_kind == "backfill" for c in loader.calls)
    cp = await _rows(
        engine,
        "SELECT window_cursor, pages_done, rows_done FROM landing.ingest_checkpoint WHERE job_id = :j",
        j=job.job_id,
    )
    assert cp == [(datetime(2025, 3, 3, tzinfo=UTC), 2, 6)]
    assert await _cursor(engine, feed) is None

    # what the worker does with a failed attempt: back to the queue, then claimed again
    async with transaction(engine, "worker:t") as conn:
        await JobStore(conn).requeue(job.job_id, "t", 0, first.error)
    again = await _claim_job(engine, job.job_id)
    crash["on"] = False
    loader2 = scripted_loader(feed, script)
    second = await _run(engine, loader2, again)
    assert (second.status, second.rows_received, second.rows_changed) == ("succeeded", 3, 3)
    assert [c.window_from.day for c in loader2.calls if c.window_from] == [3]  # chunk 3 only

    assert (await _job(engine, job.job_id))["status"] == "succeeded"
    assert await _cursor(engine, feed) is None  # backfill never moves the cursor
    versions = await _rows(
        engine,
        "SELECT count(*), count(DISTINCT source_key) FROM landing.source_record "
        "WHERE source_system_id = :s",
        s=feed.source_system_id,
    )
    assert versions == [(9, 9)]  # no duplicates after the resume
    batches = await _rows(
        engine,
        "SELECT jb.segment, b.status, b.load_kind FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY 1",
        j=job.job_id,
    )
    # one batch per chunk: chunks 1 and 2 closed 'succeeded', chunk 3 failed, the resume's batch ok
    assert batches == [
        (1, "succeeded", "backfill"),
        (2, "succeeded", "backfill"),
        (3, "failed", "backfill"),
        (4, "succeeded", "backfill"),
    ]


async def test_backfill_chunk_with_several_pages_walks_every_page_of_every_chunk(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(
        engine,
        feed,
        "backfill",
        window_from=datetime(2025, 5, 1, tzinfo=UTC),
        window_to=datetime(2025, 5, 3, tzinfo=UTC),
    )

    def script(ctx: FetchContext) -> Page:
        assert ctx.window_from is not None
        day = ctx.window_from.day
        if ctx.page_token is None:
            return Page([SourceRecord(f"{day}-a", {"d": day})], next_page_token="p2")
        return Page([SourceRecord(f"{day}-b", {"d": day})])

    loader = scripted_loader(feed, script)
    result = await _run(engine, loader, job)
    assert (result.status, result.rows_received) == ("succeeded", 4)
    assert [(c.window_from.day, c.page_token) for c in loader.calls if c.window_from] == [
        (1, None),
        (1, "p2"),
        (2, None),
        (2, "p2"),
    ]


# ---- shadow ----------------------------------------------------------------------------------------


async def test_shadow_run_writes_only_shadow_records(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "shadow", start_watermark="s0")
    naive = SourceRecord("naive", {"x": 1}, source_updated_at=datetime(2026, 1, 1))
    pages = [
        Page(_records("a", 3), next_page_token="1", watermark="w1"),
        Page([*_records("b", 1), naive], watermark="w2"),
    ]
    loader = scripted_loader(
        feed,
        pages_script(pages),
        parity_projection=classmethod(lambda cls, p: {"i": p.get("i")}),
    )
    result = await _run(engine, loader, job)
    assert (result.status, result.load_batch_id) == ("succeeded", None)
    assert (result.rows_received, result.rows_changed, result.rows_rejected) == (5, 4, 1)
    assert loader.calls[0].watermark == "s0"

    sql = "SELECT count(*) FROM landing.{} WHERE source_system_id = :s"
    for table in (
        "source_record",
        "source_record_current",
        "load_batch",
        "source_cursor",
        "rejected_row",
    ):
        assert await _rows(engine, sql.format(table), s=feed.source_system_id) == [(0,)], table
    shadow = await _rows(
        engine,
        "SELECT source_key, length(payload_hash), projection_hash IS NOT NULL "
        "FROM landing.shadow_record WHERE job_id = :j ORDER BY source_key",
        j=job.job_id,
    )
    assert shadow == [("a0", 32, True), ("a1", 32, True), ("a2", 32, True), ("b0", 32, True)]
    row = await _job(engine, job.job_id)
    assert row["status"] == "succeeded" and row["finished_at"] is not None
    # the run created the job's partition itself, before the first page (no partition, no rows)
    partition = await _rows(
        engine,
        "SELECT count(*) FROM pg_inherits WHERE inhrelid = to_regclass(:n) "
        "AND inhparent = 'landing.shadow_record'::regclass",
        n=f"landing.shadow_record_j{job.job_id}",
    )
    assert partition == [(1,)]
    linked = await _rows(
        engine, "SELECT count(*) FROM landing.ingest_job_batch WHERE job_id = :j", j=job.job_id
    )
    assert linked == [(0,)]

    # writing the same key again is an upsert on (job_id, source_key)
    async with sql_unit_of_work(engine)("test") as store:
        await store.write_shadow(job.job_id, [prepare_row(SourceRecord("a0", {"v": 9, "i": 0}))])
    count = await _rows(
        engine, "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j", j=job.job_id
    )
    assert count == [(4,)]


# ---- wave 4 ------------------------------------------------------------------------------------------


async def test_pause_requested_during_the_last_page_still_succeeds(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(feed, lambda ctx: Page(_records("a", 2), watermark="w1"))

    async def ask_pause() -> None:
        await control_job(engine, "op", job.job_id, "pause")

    _hook_after_first_fetch(loader, ask_pause)
    result = await _run(engine, loader, job)
    assert result.status == "succeeded"
    row = await _job(engine, job.job_id)
    assert (row["status"], row["control_request"]) == ("succeeded", None)
    assert await _cursor(engine, feed) == "w1"
    # the request never took effect: the control log says 'dropped' (actor = the requester)
    assert await _control_log(engine, job.job_id) == [
        ("pause", "requested", "op"),
        ("pause", "dropped", "op"),
    ]


async def test_backfill_closes_each_chunks_batch_and_a_pause_leaves_a_stopped_one(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(
        engine,
        feed,
        "backfill",
        window_from=datetime(2025, 4, 1, tzinfo=UTC),
        window_to=datetime(2025, 4, 4, tzinfo=UTC),
    )
    loader = scripted_loader(
        feed,
        lambda ctx: Page([SourceRecord(f"d{ctx.window_from.day}", {"d": 1})]),  # type: ignore[union-attr]
    )
    paused = {"done": False}
    original = loader.fetch_page

    async def pausing(ctx: FetchContext) -> Page:
        page = await original(ctx)
        if ctx.window_from is not None and ctx.window_from.day == 2 and not paused["done"]:
            paused["done"] = True
            await control_job(engine, "op", job.job_id, "pause")
        return page

    loader.fetch_page = pausing  # type: ignore[method-assign]
    result = await _run(engine, loader, job)
    assert result.status == "paused"
    segs = await _rows(
        engine,
        "SELECT jb.segment, b.status, b.rows_received FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY 1",
        j=job.job_id,
    )
    # day 1 closed 'succeeded'; day 2 was in flight when the pause came: its batch is 'stopped'
    # (the page is committed; the chunk was closed by the pause, the next chunk never opened)
    assert [(s, st) for s, st, _ in segs] == [(1, "succeeded"), (2, "stopped")]
    running = await _rows(
        engine,
        "SELECT count(*) FROM landing.load_batch WHERE source_system_id = :s AND status = 'running'",
        s=feed.source_system_id,
    )
    assert running == [(0,)]  # a backfill never leaves a batch 'running' behind


async def test_interrupted_run_closes_its_batch_stopped_not_failed(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    import asyncio

    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")

    def script(ctx: FetchContext) -> Page:
        if ctx.page_token:
            raise asyncio.CancelledError
        return Page(_records("a", 2), next_page_token="1", watermark="w1")

    with pytest.raises(asyncio.CancelledError):
        await _run(engine, scripted_loader(feed, script), job)
    rows = await _rows(
        engine,
        "SELECT b.status, b.error, b.rows_received FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j",
        j=job.job_id,
    )
    # a shutdown or cancel is not a failure of the feed
    assert rows == [("stopped", "run cancelled", 2)]
    health = await _rows(
        engine,
        "SELECT last_run_status, consecutive_failures, health FROM landing.v_feed_health "
        "WHERE source_system = :s AND entity = :e",
        s=feed.code, e=feed.entity,
    )  # fmt: skip
    assert health[0][:2] == ("stopped", 0) and health[0][2] != "stuck"


# ---- the final transaction acts on the fresh gate ----------------------------------------------------


def _three_pages() -> list[Page]:
    return [
        Page(_records("a", 2), next_page_token="1", watermark="w1"),
        Page(_records("b", 2), next_page_token="2", watermark="w2"),
        Page(_records("c", 2), watermark="w3"),
    ]


async def _pause_in_flight(engine: AsyncEngine, feed: Feed, job: JobRow) -> ScriptedLoader:
    loader = scripted_loader(feed, pages_script(_three_pages()))

    async def ask_pause() -> None:
        await control_job(engine, "op", job.job_id, "pause")

    _hook_after_first_fetch(loader, ask_pause)  # page 1's gate sees the pause: the run stops
    return loader


async def test_a_pause_resumed_before_the_final_transaction_releases_the_job_to_the_queue(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = await _pause_in_flight(engine, feed, job)

    async def resume() -> None:  # between the page's commit and the final transaction
        await control_job(engine, "ui/jane", job.job_id, "resume")

    # transactions of the run: 1 start, 2 page one (stop verdict), 3 final
    result = await _run_with_hook_after_tx(engine, loader, job, 2, resume)

    assert result.status == "released"
    row = await _job(engine, job.job_id)
    assert (row["status"], row["lease_owner"], row["control_request"]) == ("queued", None, None)
    assert row["attempts"] == 0 and row["finished_at"] is None  # released: no attempt
    segs = await _rows(
        engine,
        "SELECT jb.segment, b.status, b.rows_received FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY 1",
        j=job.job_id,
    )
    assert segs == [(1, "stopped", 2)]
    log = await _control_log(engine, job.job_id)
    assert [o for _a, o, _w in log if o in ("honoured", "dropped")] == []  # nothing applied
    assert await _cursor(engine, feed) is None

    again = await _claim_job(engine, job.job_id)  # the queue hands it out again
    loader2 = scripted_loader(feed, pages_script(_three_pages()))
    second = await _run(engine, loader2, again)
    assert second.status == "succeeded" and loader2.calls[0].page_token == "1"
    assert await _cursor(engine, feed) == "w3"


async def test_a_cancel_that_replaces_the_pause_before_the_final_transaction_cancels(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = await _pause_in_flight(engine, feed, job)

    async def cancel() -> None:
        await control_job(engine, "ui/bob", job.job_id, "cancel")

    result = await _run_with_hook_after_tx(engine, loader, job, 2, cancel)

    assert result.status == "cancelled"
    row = await _job(engine, job.job_id)
    assert (row["status"], row["control_request"], row["lease_owner"]) == ("cancelled", None, None)
    assert row["finished_at"] is not None
    log = await _control_log(engine, job.job_id)
    assert ("cancel", "honoured", "ui/bob") in log
    # the replaced pause is logged as dropped (its requester), nothing else is
    assert [(a, w) for a, o, w in log if o == "dropped"] == [("pause", "op")]
    wm = await _rows(
        engine,
        "SELECT b.status, b.watermark_to FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j",
        j=job.job_id,
    )
    assert wm == [("stopped", None)]  # a cancel records no watermark
    assert await _cursor(engine, feed) is None


# ---- a shutdown release never leaves a batch 'running' ---------------------------------------------


class _NoPool:
    def session_for(self, loader_cls: type) -> None:
        return None

    async def aclose(self) -> None:
        pass


def _worker(engine: AsyncEngine) -> Worker:
    return Worker(engine, Settings(_env_file=None), _NoPool(), worker_id="t")  # type: ignore[call-arg,arg-type]


async def _assert_released_with_no_running_batch(
    engine: AsyncEngine, job: JobRow, feed: Feed
) -> None:
    """The worker's shutdown release after a cancelled run: a queued job, no attempt spent, and every
    batch the job opened is closed (the ones the runner could not close are 'stopped', 'worker
    shutdown': a shutdown is not a failure of the feed)."""
    stuck = await _rows(
        engine,
        "SELECT b.load_batch_id FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j AND b.status = 'running'",
        j=job.job_id,
    )
    assert stuck, "the scenario must leave a batch running before the release"
    await _worker(engine)._release_after_cancel("t", job)
    row = await _job(engine, job.job_id)
    assert (row["status"], row["lease_owner"], row["attempts"]) == ("queued", None, 0)
    after = await _rows(
        engine,
        "SELECT b.status, b.error, b.finished_at IS NOT NULL FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY jb.segment",
        j=job.job_id,
    )
    assert all(status != "running" for status, _, _ in after)
    assert any((s, e, f) == ("stopped", "worker shutdown", True) for s, e, f in after), (
        after
    )  # the stuck batch(es)


async def _cancel_while_fetching(
    engine: AsyncEngine, job: JobRow, feed: Feed, *, close_raises: BaseException | None
) -> None:
    """Cancel a run that is blocked in its first fetch (its batch is open); optionally the
    runner's own close of the batch fails with ``close_raises``."""
    started = asyncio.Event()

    async def block(ctx: FetchContext) -> Page:
        started.set()
        await asyncio.sleep(30)
        raise AssertionError("not reached")

    loader = scripted_loader(feed, lambda ctx: Page([]))
    loader.fetch_page = block  # type: ignore[method-assign]
    task = asyncio.create_task(_run(engine, loader, job))
    await asyncio.wait_for(started.wait(), 10)
    if close_raises is not None:

        async def broken(*a: Any, **k: Any) -> None:
            raise close_raises

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(runner_mod, "_close_failed", broken)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    else:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_release_after_cancel_closes_a_batch_the_runners_own_close_left_running(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "manual")
    await _cancel_while_fetching(engine, job, feed, close_raises=RuntimeError("db hiccup"))
    await _assert_released_with_no_running_batch(engine, job, feed)


async def test_release_after_cancel_when_the_cancel_landed_inside_the_runners_except_handler(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """A retryable failure: the runner's ``except Exception`` handler awaits the batch close, and a
    CancelledError arriving there is not caught by the BaseException clause that follows."""
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "manual")

    def boom(ctx: FetchContext) -> Page:
        raise RuntimeError("source connection reset")

    async def cancelled_close(*a: Any, **k: Any) -> None:
        raise asyncio.CancelledError

    loader = scripted_loader(feed, boom)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(runner_mod, "_close_failed", cancelled_close)
        with pytest.raises(asyncio.CancelledError):
            await _run(engine, loader, job)
    await _assert_released_with_no_running_batch(engine, job, feed)


async def test_release_after_cancel_when_the_cancel_landed_on_the_backfill_chunk_roll(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """The chunk-roll page commits (the next chunk's batch is open and linked) and the cancel lands
    right after it: the runner still holds the previous, already closed, batch id."""
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(
        engine,
        feed,
        "backfill",
        window_from=datetime(2025, 5, 1, tzinfo=UTC),
        window_to=datetime(2025, 5, 4, tzinfo=UTC),
    )
    loader = scripted_loader(
        feed,
        lambda ctx: Page([SourceRecord(f"d{ctx.window_from.day}", {"d": 1})]),  # type: ignore[union-attr]
    )

    async def cancel() -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await _run_with_hook_after_tx(engine, loader, job, ROLL_TX, cancel)
    segs = await _rows(
        engine,
        "SELECT jb.segment, b.status FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY 1",
        j=job.job_id,
    )
    assert segs == [(1, "succeeded"), (2, "running")], segs
    await _assert_released_with_no_running_batch(engine, job, feed)


async def _lost_ack_on_the_chunk_roll(engine: AsyncEngine, feed: Feed) -> tuple[JobRow, RunResult]:
    """The chunk-roll page commits (the next batch is open and linked) but the acknowledgement is
    lost: the runner sees an error, holds the OLD batch id, and returns failed/retryable."""
    job = await _enqueue_and_claim(
        engine,
        feed,
        "backfill",
        window_from=datetime(2025, 5, 1, tzinfo=UTC),
        window_to=datetime(2025, 5, 4, tzinfo=UTC),
    )
    loader = scripted_loader(
        feed,
        lambda ctx: Page([SourceRecord(f"d{ctx.window_from.day}", {"d": 1})]),  # type: ignore[union-attr]
    )

    async def lost_ack() -> None:
        raise ConnectionError("commit acknowledgement lost")

    result = await _run_with_hook_after_tx(engine, loader, job, ROLL_TX, lost_ack)
    assert result.status == "failed" and result.retryable
    segs = await _rows(
        engine,
        "SELECT jb.segment, b.status FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY 1",
        j=job.job_id,
    )
    assert segs == [(1, "succeeded"), (2, "running")], segs  # the orphan: nothing closed it
    return job, result


async def _batch_states(engine: AsyncEngine, job: JobRow) -> list[tuple[Any, ...]]:
    return await _rows(
        engine,
        "SELECT jb.segment, b.status FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY 1",
        j=job.job_id,
    )


async def test_requeue_closes_a_batch_the_runner_lost_track_of(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """E3: a lost commit acknowledgement leaves the NEXT batch 'running' (v_feed_health would show
    'stuck' forever); the requeue of the failed run closes it in the same transaction."""
    feed = await register_feed(engine)
    job, result = await _lost_ack_on_the_chunk_roll(engine, feed)
    await _worker(engine)._retry_or_fail("t", job, result.error, _JobOutcome())
    assert (await _job(engine, job.job_id))["status"] == "queued"
    assert await _batch_states(engine, job) == [(1, "succeeded"), (2, "failed")]
    stuck = await _rows(
        engine,
        "SELECT health FROM landing.v_feed_health WHERE source_system = :s AND entity = :e",
        s=feed.code, e=feed.entity,
    )  # fmt: skip
    assert stuck != [("stuck",)]


async def test_fail_closes_a_batch_the_runner_lost_track_of(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job, _ = await _lost_ack_on_the_chunk_roll(engine, feed)
    async with transaction(engine, "worker:t") as conn:
        await JobStore(conn).fail(job.job_id, "t", "gave up")
    assert (await _job(engine, job.job_id))["status"] == "failed"
    assert await _batch_states(engine, job) == [(1, "succeeded"), (2, "failed")]


async def test_requeue_and_fail_by_a_non_owner_close_nothing(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """Owner-fenced: the batches of a job somebody else holds are left alone."""
    feed = await register_feed(engine)
    job, _ = await _lost_ack_on_the_chunk_roll(engine, feed)
    async with transaction(engine, "worker:other") as conn:
        await JobStore(conn).requeue(job.job_id, "someone-else", 1.0, "x")
        await JobStore(conn).fail(job.job_id, "someone-else", "x")
    assert (await _job(engine, job.job_id))["status"] == "running"
    assert await _batch_states(engine, job) == [(1, "succeeded"), (2, "running")]


async def test_release_after_cancel_is_fenced_by_the_owner(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """Another worker owns the job: nothing is released and nothing is closed."""
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "manual")
    await _cancel_while_fetching(engine, job, feed, close_raises=RuntimeError("db hiccup"))
    async with transaction(engine, "worker:other") as conn:
        assert await JobStore(conn).release_after_cancel(job.job_id, "someone-else") is False
    row = await _job(engine, job.job_id)
    assert (row["status"], row["lease_owner"]) == ("running", "t")
    running = await _rows(
        engine,
        "SELECT count(*) FROM landing.ingest_job_batch jb JOIN landing.load_batch b "
        "USING (load_batch_id) WHERE jb.job_id = :j AND b.status = 'running'",
        j=job.job_id,
    )
    assert running == [(1,)]
