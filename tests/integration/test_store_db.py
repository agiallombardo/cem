"""LandingStore and the runner's landing writes against a real PostgreSQL 17."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction
from cem.ingestion.base import Page, SourceRecord
from cem.ingestion.jobs import JobStore
from cem.ingestion.runner import describe_error, prepare_row, run_job, run_loader
from cem.ingestion.store import Checkpoint, FeedInfo, sql_unit_of_work
from tests.integration.conftest import (
    Feed,
    make_session,
    pages_script,
    register_feed,
    scripted_loader,
)
from tests.integration.test_ingest_e2e_db import _enqueue_and_claim

pytestmark = pytest.mark.integration


async def _scalar(engine: AsyncEngine, sql: str, **params: object) -> object:
    async with transaction(engine, "test") as conn:
        return (await conn.execute(text(sql), params)).scalar_one()


async def _feed_info(engine: AsyncEngine, feed: Feed) -> FeedInfo:
    async with sql_unit_of_work(engine)("test") as store:
        info = await store.find_feed(feed.code, feed.entity)
    assert info is not None
    return info


async def _write(
    engine: AsyncEngine, info: FeedInfo, records: list[SourceRecord], received_at: datetime
) -> int:
    async with sql_unit_of_work(engine)("test") as store:
        batch_id = await store.start_batch(info, "delta")
        return await store.write_records(
            info, batch_id, [prepare_row(r) for r in records], received_at
        )


async def test_find_feed_and_unknown_feed(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    assert (info.entity, info.lands_in, info.is_enabled, info.retired_at) == (
        "account",
        "landing",
        True,
        None,
    )
    async with sql_unit_of_work(engine)("test") as store:
        assert await store.find_feed(feed.code, "nope") is None


async def test_new_keys_insert_record_and_current(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    now = datetime.now(UTC)
    changed = await _write(
        engine, info, [SourceRecord("a", {"v": 1}), SourceRecord("b", {"v": 1})], now
    )
    assert changed == 2
    sql = "SELECT count(*) FROM landing.{} WHERE source_system_id = :s"
    assert await _scalar(engine, sql.format("source_record"), s=feed.source_system_id) == 2
    assert await _scalar(engine, sql.format("source_record_current"), s=feed.source_system_id) == 2


async def test_unchanged_resend_writes_nothing_changed_payload_writes_a_version(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    loader = scripted_loader(feed, lambda ctx: Page([SourceRecord("a", {"v": 1})]))
    r1 = await run_loader(loader, engine, session=make_session())
    r2 = await run_loader(loader, engine, session=make_session())
    assert (r1.status, r1.rows_changed) == ("succeeded", 1)
    assert (r2.status, r2.rows_received, r2.rows_changed) == ("succeeded", 1, 0)
    count = "SELECT count(*) FROM landing.source_record WHERE source_system_id = :s"
    assert await _scalar(engine, count, s=feed.source_system_id) == 1

    changed = scripted_loader(feed, lambda ctx: Page([SourceRecord("a", {"v": 2})]))
    r3 = await run_loader(changed, engine, session=make_session())
    assert r3.rows_changed == 1
    assert await _scalar(engine, count, s=feed.source_system_id) == 2
    current = "SELECT payload_hash FROM landing.source_record_current WHERE source_system_id = :s"
    newest = (
        "SELECT payload_hash FROM landing.source_record WHERE source_system_id = :s "
        "ORDER BY source_record_id DESC LIMIT 1"
    )
    assert await _scalar(engine, current, s=feed.source_system_id) == await _scalar(
        engine, newest, s=feed.source_system_id
    )


async def test_duplicate_key_in_one_page_keeps_the_last_version(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    loader = scripted_loader(
        feed, lambda ctx: Page([SourceRecord("a", {"v": 1}), SourceRecord("a", {"v": 2})])
    )
    result = await run_loader(loader, engine, session=make_session())
    assert (result.status, result.rows_changed) == ("succeeded", 1)  # only the last version changes
    expected = prepare_row(SourceRecord("a", {"v": 2})).payload_hash
    got = await _scalar(
        engine,
        "SELECT payload_hash FROM landing.source_record_current WHERE source_system_id = :s",
        s=feed.source_system_id,
    )
    assert bytes(got) == expected  # type: ignore[arg-type]


async def test_partitionless_received_at_is_a_row_error_and_the_savepoint_recovers(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    old = datetime(2024, 6, 1, tzinfo=UTC)  # partitions start in 2025
    async with sql_unit_of_work(engine)("test") as store:
        batch_id = await store.start_batch(info, "delta")
        with pytest.raises(IntegrityError):
            async with store.savepoint():
                await store.write_records(
                    info, batch_id, [prepare_row(SourceRecord("x", {"v": 1}))], old
                )
        # the transaction is still usable after the rolled-back savepoint
        await store.write_records(
            info, batch_id, [prepare_row(SourceRecord("y", {"v": 1}))], datetime.now(UTC)
        )
    count = "SELECT count(*) FROM landing.source_record WHERE source_system_id = :s"
    assert await _scalar(engine, count, s=feed.source_system_id) == 1


async def test_bad_rows_go_to_rejected_row_without_failing_the_page(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    records = [
        SourceRecord("good-1", {"v": 1}),
        SourceRecord("naive", {"v": 1}, source_updated_at=datetime(2026, 1, 1)),  # naive: rejected
        SourceRecord("nul", {"v": "bad\u0000value"}),  # jsonb refuses \u0000: a DataError
        SourceRecord("good-2", {"v": 2}),
    ]
    result = await run_loader(
        scripted_loader(feed, lambda ctx: Page(records)), engine, session=make_session()
    )
    assert (result.status, result.rows_received, result.rows_changed, result.rows_rejected) == (
        "succeeded",
        4,
        2,
        2,
    )
    async with transaction(engine, "test") as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT source_key, reason, payload FROM landing.rejected_row "
                    "WHERE source_system_id = :s ORDER BY source_key"
                ),
                {"s": feed.source_system_id},
            )
        ).all()
        batch = (
            await conn.execute(
                text(
                    "SELECT status, rows_rejected FROM landing.load_batch WHERE load_batch_id = :i"
                ),
                {"i": result.load_batch_id},
            )
        ).one()
    assert [r[0] for r in rows] == ["naive", "nul"]
    assert tuple(batch) == ("succeeded", 2)


async def test_checkpoint_commits_with_the_page_and_a_failed_run_is_recorded(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    pages = [
        Page([SourceRecord("a", {"v": 1})], next_page_token="1", watermark="w1"),
        Page([SourceRecord("b", {"v": 1})], next_page_token="2", watermark="w2"),
        Page([SourceRecord("c", {"v": 1})], watermark="w3"),
    ]
    script = pages_script(pages)

    def crashing(ctx):  # type: ignore[no-untyped-def]
        if ctx.page_token == "2":
            raise RuntimeError("upstream down")
        return script(ctx)

    async with transaction(engine, "test") as conn:
        job = await JobStore(conn).enqueue(
            kind="manual",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="test",
        )
        jobs = await JobStore(conn).claim("w1", 3600, 5)
    mine = [j for j in jobs if j.job_id == job.job_id]
    assert mine, "claim did not return the job"
    failed = await run_job(
        scripted_loader(feed, crashing), mine[0], sql_unit_of_work(engine), make_session()
    )
    assert failed.status == "failed"
    assert failed.error == "RuntimeError: unexpected error"
    async with transaction(engine, "test") as conn:
        batch = (
            await conn.execute(
                text(
                    "SELECT status, error, rows_received FROM landing.load_batch WHERE load_batch_id = :i"
                ),
                {"i": failed.load_batch_id},
            )
        ).one()
        cp = (
            await conn.execute(
                text(
                    "SELECT page_token, watermark, pages_done, rows_done FROM landing.ingest_checkpoint WHERE job_id = :j"
                ),
                {"j": job.job_id},
            )
        ).one()
        cursor = (
            await conn.execute(
                text("SELECT count(*) FROM landing.source_cursor WHERE source_system_id = :s"),
                {"s": feed.source_system_id},
            )
        ).scalar_one()
    assert tuple(batch) == ("failed", "RuntimeError: unexpected error", 2)
    assert tuple(cp) == ("2", "w2", 2, 2)  # pages 1 and 2 are committed, the crash was on page 3
    assert cursor == 0  # a failed delta job never moves the cursor


async def test_ingest_job_batch_segments_are_numbered_per_job(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        job = await JobStore(conn).enqueue(
            kind="manual",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="test",
        )
    info = await _feed_info(engine, feed)
    async with sql_unit_of_work(engine)("test") as store:
        for _ in range(3):
            batch_id = await store.start_batch(info, "delta")
            await store.link_batch(job.job_id, batch_id)
    async with transaction(engine, "test") as conn:
        segments = (
            (
                await conn.execute(
                    text(
                        "SELECT segment FROM landing.ingest_job_batch WHERE job_id = :j ORDER BY 1"
                    ),
                    {"j": job.job_id},
                )
            )
            .scalars()
            .all()
        )
    assert segments == [1, 2, 3]


async def test_cursor_moves_only_when_a_delta_job_succeeds(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    async with sql_unit_of_work(engine)("test") as store:
        assert await store.get_watermark(info) is None
        await store.save_cursor(info, "wm-1")
        await store.save_cursor(info, "wm-2")
        assert await store.get_watermark(info) == "wm-2"
        # last_success_at is the DATABASE clock (the transaction's now()), not the app's
        stamped = (
            await store.conn.execute(
                text(
                    "SELECT last_success_at = now() FROM landing.source_cursor "
                    "WHERE source_system_id = :s AND entity = :e"
                ),
                {"s": info.source_system_id, "e": info.entity},
            )
        ).scalar_one()
        assert stamped is True

    # a direct delta run that succeeds moves it
    ok = scripted_loader(feed, lambda ctx: Page([SourceRecord("a", {"v": 1})], watermark="wm-3"))
    result = await run_loader(ok, engine, session=make_session())
    assert result.status == "succeeded"
    async with sql_unit_of_work(engine)("test") as store:
        assert await store.get_watermark(info) == "wm-3"

    # and the next run starts from that cursor
    assert ok.calls[0].watermark == "wm-2"
    nxt = scripted_loader(feed, lambda ctx: Page([]))
    await run_loader(nxt, engine, session=make_session())
    assert nxt.calls[0].watermark == "wm-3"

    # a failing delta run leaves it alone
    def boom(ctx):  # type: ignore[no-untyped-def]
        raise RuntimeError("nope")

    bad = await run_loader(scripted_loader(feed, boom), engine, session=make_session())
    assert bad.status == "failed"
    async with sql_unit_of_work(engine)("test") as store:
        assert await store.get_watermark(info) == "wm-3"


async def test_checkpoint_roundtrip_and_job_control_read(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        job = await JobStore(conn).enqueue(
            kind="backfill",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="test",
            window_from=datetime(2025, 1, 1, tzinfo=UTC),
            window_to=datetime(2025, 1, 4, tzinfo=UTC),
        )
    cp = Checkpoint("tok", "wm", datetime(2025, 1, 2, tzinfo=UTC), 3, 30)
    async with sql_unit_of_work(engine)("test") as store:
        assert await store.load_checkpoint(job.job_id) == Checkpoint()
        await store.save_checkpoint(job.job_id, cp)
        await store.save_checkpoint(job.job_id, Checkpoint(None, "wm2", None, 4, 40))
    async with sql_unit_of_work(engine)("test") as store:
        assert await store.load_checkpoint(job.job_id) == Checkpoint(None, "wm2", None, 4, 40)
        assert await store.job_control(job.job_id) == ("queued", None, None)


# ---- wave 4: current-first upsert, backfill, bisection, NUL keys ---------------------------------


async def _write_mode(
    engine: AsyncEngine, info: FeedInfo, records: list[SourceRecord], *, backfill: bool = False
) -> int:
    async with sql_unit_of_work(engine)("test") as store:
        batch_id = await store.start_batch(info, "backfill" if backfill else "delta")
        return await store.write_records(
            info,
            batch_id,
            [prepare_row(r) for r in records],
            datetime.now(UTC),
            backfill=backfill,
        )


async def test_live_write_returns_only_really_changed_keys(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    assert (
        await _write_mode(engine, info, [SourceRecord("a", {"v": 1}), SourceRecord("b", {"v": 1})])
        == 2
    )
    # same bytes again: the upsert's WHERE returns nothing, history gets nothing
    assert (
        await _write_mode(engine, info, [SourceRecord("a", {"v": 1}), SourceRecord("b", {"v": 2})])
        == 1
    )
    count = "SELECT count(*) FROM landing.source_record WHERE source_system_id = :s"
    assert await _scalar(engine, count, s=feed.source_system_id) == 3


async def test_concurrent_lanes_writing_one_key_leave_current_equal_to_the_newest_history(
    engine: AsyncEngine,
) -> None:
    import asyncio

    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    versions = [[SourceRecord("k", {"v": i})] for i in range(8)]
    results = await asyncio.gather(*(_write_mode(engine, info, v) for v in versions))
    assert sum(results) == 8  # every distinct version changed current exactly once, in some order
    hist = "SELECT count(*) FROM landing.source_record WHERE source_system_id = :s"
    assert await _scalar(engine, hist, s=feed.source_system_id) == 8
    cur = "SELECT payload_hash FROM landing.source_record_current WHERE source_system_id = :s"
    newest = (
        "SELECT payload_hash FROM landing.source_record WHERE source_system_id = :s "
        "ORDER BY source_record_id DESC LIMIT 1"
    )
    assert bytes(await _scalar(engine, cur, s=feed.source_system_id)) == bytes(  # type: ignore[arg-type]
        await _scalar(engine, newest, s=feed.source_system_id)  # type: ignore[arg-type]
    )


async def test_backfill_never_moves_current_to_an_older_version(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    await _write_mode(engine, info, [SourceRecord("a", {"v": "live-new"})])
    live = prepare_row(SourceRecord("a", {"v": "live-new"})).payload_hash

    # a backfill chunk carries an OLDER version of a, and a key that is new
    old = [SourceRecord("a", {"v": "historic"}), SourceRecord("z", {"v": "only-in-history"})]
    assert await _write_mode(engine, info, old, backfill=True) == 2

    cur = "SELECT payload_hash FROM landing.source_record_current WHERE source_system_id = :s AND source_key = 'a'"
    assert bytes(await _scalar(engine, cur, s=feed.source_system_id)) == live  # type: ignore[arg-type]
    n = "SELECT count(*) FROM landing.source_record_current WHERE source_system_id = :s"
    assert await _scalar(engine, n, s=feed.source_system_id) == 2  # z got a current row
    hist = "SELECT count(*) FROM landing.source_record WHERE source_system_id = :s AND source_key = 'a'"
    assert await _scalar(engine, hist, s=feed.source_system_id) == 2  # history has both versions

    # a replayed chunk (crash + resume) adds nothing
    assert await _write_mode(engine, info, old, backfill=True) == 0
    assert await _scalar(engine, hist, s=feed.source_system_id) == 2


async def test_bisection_rejects_only_the_bad_row_and_every_other_row_lands(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    records = [SourceRecord(f"k{i}", {"v": i}) for i in range(20)]
    records.insert(13, SourceRecord("bad", {"v": "nul\u0000"}))
    result = await run_loader(
        scripted_loader(feed, lambda ctx: Page(records)), engine, session=make_session()
    )
    assert (result.status, result.rows_changed, result.rows_rejected) == ("succeeded", 20, 1)
    keys = "SELECT source_key FROM landing.rejected_row WHERE source_system_id = :s"
    assert await _scalar(engine, keys, s=feed.source_system_id) == "bad"


async def test_every_row_failing_with_the_same_sqlstate_fails_the_batch(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cem.ingestion.store import LandingStore

    original = LandingStore.write_records

    async def old_received_at(self, feed, batch_id, rows, received_at, **kw):  # type: ignore[no-untyped-def]
        return await original(self, feed, batch_id, rows, datetime(2024, 6, 1, tzinfo=UTC), **kw)

    monkeypatch.setattr(LandingStore, "write_records", old_received_at)  # no partition for 2024
    feed = await register_feed(engine)
    records = [SourceRecord(f"k{i}", {"v": i}) for i in range(6)]
    result = await run_loader(
        scripted_loader(feed, lambda ctx: Page(records)), engine, session=make_session()
    )
    assert result.status == "failed" and "23514" in str(result.error)
    assert not result.retryable  # the same write would fail again: no retry loop
    n = "SELECT count(*) FROM landing.rejected_row WHERE source_system_id = :s"
    assert await _scalar(engine, n, s=feed.source_system_id) == 0  # not rejected row by row
    st = "SELECT status FROM landing.load_batch WHERE load_batch_id = :i"
    assert await _scalar(engine, st, i=result.load_batch_id) == "failed"


async def test_a_missing_partition_is_systemic_even_for_one_row(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E2(b): the last chunk can hold a single valid row; it must abort the run, not be rejected
    while the cursor advances over skipped data."""
    from cem.ingestion.store import LandingStore

    original = LandingStore.write_records

    async def old_received_at(self, feed, batch_id, rows, received_at, **kw):  # type: ignore[no-untyped-def]
        return await original(self, feed, batch_id, rows, datetime(2024, 6, 1, tzinfo=UTC), **kw)

    monkeypatch.setattr(LandingStore, "write_records", old_received_at)
    feed = await register_feed(engine)
    result = await run_loader(
        scripted_loader(feed, lambda ctx: Page([SourceRecord("only", {"v": 1})])),
        engine,
        session=make_session(),
    )
    assert result.status == "failed" and not result.retryable and "23514" in str(result.error)
    n = "SELECT count(*) FROM landing.rejected_row WHERE source_system_id = :s"
    assert await _scalar(engine, n, s=feed.source_system_id) == 0
    cur = "SELECT count(*) FROM landing.source_cursor WHERE source_system_id = :s"
    assert await _scalar(engine, cur, s=feed.source_system_id) == 0  # the cursor did not advance


async def test_a_chunk_where_every_row_has_a_bad_payload_string_is_rejected_not_systemic(
    engine: AsyncEngine,
) -> None:
    """E2(a): two rows that both carry NUL / a lone-surrogate escape in a payload string fail with
    class 22 (22P05 / 22P02): their own value, whatever the chunk size."""
    feed = await register_feed(engine)
    records = [
        SourceRecord("a", {"v": "nul\u0000"}),
        SourceRecord("b", {"v": "lone\ud83d"}),
    ]
    result = await run_loader(
        scripted_loader(feed, lambda ctx: Page(records)), engine, session=make_session()
    )
    assert (result.status, result.rows_changed, result.rows_rejected) == ("succeeded", 0, 2)


async def test_a_lone_surrogate_in_a_source_key_is_rejected_with_a_null_key(
    engine: AsyncEngine,
) -> None:
    """E1: psycopg cannot encode a lone surrogate (a bare UnicodeEncodeError, not a DataError);
    the row is rejected up front and its key stored as NULL, so the feed is not stuck."""
    from cem.ingestion.base import SourceReject
    from cem.ingestion.store import Reject

    feed = await register_feed(engine)
    page = Page(
        [SourceRecord("ok", {"v": 1}), SourceRecord("bad\ud83d", {"v": 2})],
        rejects=[SourceReject("also\ud83dbad", "source refused the item")],
    )
    result = await run_loader(
        scripted_loader(feed, lambda ctx: page), engine, session=make_session()
    )
    assert (result.status, result.rows_changed, result.rows_rejected) == ("succeeded", 1, 2)
    sql = "SELECT count(*) FROM landing.rejected_row WHERE source_system_id = :s AND source_key IS NULL"
    assert await _scalar(engine, sql, s=feed.source_system_id) == 2

    # and the store copes with such a key and reason handed to it directly (one-row fallback too)
    info = await _feed_info(engine, feed)
    async with sql_unit_of_work(engine)("test") as store:
        batch_id = await store.start_batch(info, "delta")
        await store.reject(
            info, batch_id, [Reject("x\ud800y", "why\ud800", None), Reject("fine", "r", None)]
        )
    assert await _scalar(engine, sql, s=feed.source_system_id) == 3


async def test_a_nul_in_a_source_key_is_rejected_and_stored_with_a_null_key(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    records = [SourceRecord("ok", {"v": 1}), SourceRecord("a\x00b", {"v": 2})]
    result = await run_loader(
        scripted_loader(feed, lambda ctx: Page(records)), engine, session=make_session()
    )
    assert (result.status, result.rows_changed, result.rows_rejected) == ("succeeded", 1, 1)
    sql = "SELECT count(*) FROM landing.rejected_row WHERE source_system_id = :s AND source_key IS NULL"
    assert await _scalar(engine, sql, s=feed.source_system_id) == 1

    # and the store itself copes with a NUL key it is handed directly (multi-row insert)
    from cem.ingestion.store import Reject

    info = await _feed_info(engine, feed)
    async with sql_unit_of_work(engine)("test") as store:
        batch_id = await store.start_batch(info, "delta")
        await store.reject(
            info,
            batch_id,
            [Reject("x\x00y", "why\x00", None), Reject("fine", "reason", '{"a":1}')],
        )
    assert await _scalar(engine, sql, s=feed.source_system_id) == 2


# ---- round 5: gate renewal only when due, end_job on the database clock, safe error text ----------


async def _xmin(engine: AsyncEngine, job_id: int) -> int:
    sql = "SELECT xmin::text::bigint FROM landing.ingest_job WHERE job_id = :j"
    return int(await _scalar(engine, sql, j=job_id))  # type: ignore[call-overload]


async def _set_lease_left(engine: AsyncEngine, job_id: int, seconds: float) -> None:
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET lease_until = clock_timestamp() "
                "+ make_interval(secs => :s) WHERE job_id = :j"
            ),
            {"j": job_id, "s": seconds},
        )


async def test_the_gate_reports_renew_due_and_a_lease_that_is_not_due_is_never_written(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    from cem.config import get_settings

    lease = float(get_settings().ingest_lease_s)
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    assert job.lease_owner is not None

    await _set_lease_left(engine, job.job_id, lease * 0.9)  # more than half left: not due
    before = await _xmin(engine, job.job_id)
    async with sql_unit_of_work(engine)("test") as store:
        gate = await store.job_gate(job.job_id, job.lease_owner)
    assert gate.status == "running" and gate.renew_due is False
    assert await _xmin(engine, job.job_id) == before  # no UPDATE ran: no new row version

    await _set_lease_left(engine, job.job_id, lease * 0.1)  # under half left: due
    before = await _xmin(engine, job.job_id)
    async with sql_unit_of_work(engine)("test") as store:
        gate = await store.job_gate(job.job_id, job.lease_owner)
    assert gate.renew_due is True
    assert await _xmin(engine, job.job_id) != before  # renewed at the end of the unit
    left = await _scalar(
        engine,
        "SELECT extract(epoch FROM lease_until - clock_timestamp()) FROM landing.ingest_job "
        "WHERE job_id = :j",
        j=job.job_id,
    )
    assert float(left) > lease * 0.9  # type: ignore[arg-type]


async def test_end_job_stamps_finished_at_from_the_database_clock(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    assert job.lease_owner is not None
    async with sql_unit_of_work(engine)("test") as store:
        await store.end_job(job.job_id, job.lease_owner, "succeeded", None)
    sql = (
        "SELECT status = 'succeeded' AND finished_at > clock_timestamp() - interval '1 minute' "
        "AND finished_at <= clock_timestamp() FROM landing.ingest_job WHERE job_id = :j"
    )
    assert await _scalar(engine, sql, j=job.job_id) is True


async def test_describe_error_stores_no_value_from_a_real_database_error(
    engine: AsyncEngine,
) -> None:
    async def failure(sql: str) -> Exception:
        try:
            async with transaction(engine, "test") as conn:
                await conn.execute(text(sql))
        except Exception as exc:
            return exc
        raise AssertionError("the statement was expected to fail")

    data = describe_error(await failure("SELECT CAST('ACME secret' AS integer)"))
    assert "ACME" not in data and "secret" not in data
    assert data == "InvalidTextRepresentation [22P02]: database error"

    async with transaction(engine, "test") as conn:
        await conn.execute(text("CREATE TEMP TABLE r5_probe (k text PRIMARY KEY)"))
        await conn.execute(text("INSERT INTO r5_probe VALUES ('ACME secret')"))
        try:
            await conn.execute(text("INSERT INTO r5_probe VALUES ('ACME secret')"))
        except IntegrityError as exc:
            unique = describe_error(exc)
    assert (
        unique
        == 'UniqueViolation [23505]: duplicate key value violates unique constraint "r5_probe_pkey"'
    )
    assert "ACME" not in unique  # DETAIL ("Key (k)=(ACME secret)") is never stored


async def test_finish_batch_never_stamps_finished_at_before_started_at(engine: AsyncEngine) -> None:
    """Finding 18: a started_at ahead of the database clock (clock step back, replica promotion)
    must not make load_batch_check1 refuse the close; finished_at is GREATEST(clock, started_at)."""
    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    async with sql_unit_of_work(engine)("test") as store:
        batch_id = await store.start_batch(info, "delta")
        await store.conn.execute(
            text(
                "UPDATE landing.load_batch SET started_at = clock_timestamp() + interval '1 hour' "
                "WHERE load_batch_id = :b"
            ),
            {"b": batch_id},
        )
        assert await store.finish_batch(
            batch_id,
            status="succeeded",
            received=0,
            changed=0,
            rejected=0,
            watermark_to=None,
            error=None,
        )
    ok = "SELECT finished_at >= started_at FROM landing.load_batch WHERE load_batch_id = :b"
    assert await _scalar(engine, ok, b=batch_id) is True
