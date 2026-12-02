"""Runner contract with a transactional fake store: no database."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from sqlalchemy.exc import DataError, IntegrityError, StatementError

from cem.config import get_settings
from cem.ingestion import runner as runner_mod
from cem.ingestion.base import Page, SourceRecord, SourceReject
from cem.ingestion.errors import FeedDisabledError, FeedNotRegisteredError, InvalidJobRequestError
from cem.ingestion.hashing import payload_hash
from cem.ingestion.runner import (
    _is_retryable,
    control_verdict,
    describe_error,
    prepare_row,
    prepare_rows,
    run_job,
    run_loader,
)
from cem.ingestion.store import Checkpoint, FeedInfo, RejectIndexUnusableError
from tests.unit.fakes import (
    CORE,
    DAY,
    NOW,
    FakePgError,
    PagedLoader,
    WindowedLoader,
    World,
    make_job,
    rec,
)

SESSION: Any = object()  # loaders under test never touch the session
START = datetime(2026, 1, 1, tzinfo=UTC)


async def run(world: World, loader: Any, job: Any = None, batch_size: int = 100) -> Any:
    return await run_job(loader, job, world.uow(), SESSION, batch_size=batch_size)


# ---- the ingestion contract ---------------------------------------------------------------------


async def test_unregistered_feed_loads_nothing() -> None:
    world = World(feed=None)
    with pytest.raises(FeedNotRegisteredError):
        await run(world, PagedLoader([[rec("a")]]))
    assert world.batches == {} and not any(":start_batch" in e for e in world.events)


@pytest.mark.parametrize(
    "feed",
    [
        FeedInfo(1, 10, "account", "landing", False, None),
        FeedInfo(1, 10, "account", "landing", True, NOW),
    ],
)
async def test_disabled_or_retired_feed_refused(feed: FeedInfo) -> None:
    world = World(feed=feed)
    with pytest.raises(FeedDisabledError):
        await run(world, PagedLoader([[rec("a")]]))
    assert world.batches == {}


async def test_direct_run_writes_changed_only_and_advances_cursor() -> None:
    world = World()
    world.cursor = "w0"
    same = rec("same", v=1)
    world.current["same"] = (payload_hash(same.payload), False)
    world.current["chg"] = (payload_hash({"v": 1}), False)
    loader = PagedLoader([[rec("new", v=1), same, rec("chg", v=2)]])

    result = await run(world, loader)

    assert loader.seen[0].watermark == "w0"  # started at the stored cursor
    assert (result.status, result.rows_received, result.rows_changed, result.rows_rejected) == (
        "succeeded", 3, 2, 0,
    )  # fmt: skip
    assert [w.record.source_key for w in world.written] == ["new", "chg"]
    assert world.cursor == "w1"
    assert world.batches[1]["status"] == "succeeded" and world.batches[1]["load_kind"] == "delta"


async def test_batch_row_is_written_in_its_own_transactions() -> None:
    world = World()
    await run(world, PagedLoader([[rec("a")]]))
    assert world.events == [
        "tx1:start_batch:delta",
        "tx2:write:['a']",
        "tx3:finish:succeeded",
        "tx3:cursor:w1",
    ]


async def test_unchanged_rerun_writes_nothing() -> None:
    world = World()
    await run(world, PagedLoader([[rec("a"), rec("b")]]))
    result = await run(world, PagedLoader([[rec("a"), rec("b")]]))
    assert result.rows_received == 2 and result.rows_changed == 0


async def test_deleted_flag_change_is_a_change() -> None:
    world = World()
    await run(world, PagedLoader([[rec("a")]]))
    gone = SourceRecord("a", {"v": 1}, is_deleted=True, source_updated_at=NOW)
    assert (await run(world, PagedLoader([[gone]]))).rows_changed == 1


async def test_failure_is_recorded_in_its_own_transaction_and_cursor_not_advanced() -> None:
    world = World()
    world.cursor = "w0"
    result = await run(world, PagedLoader([[rec("a")], [rec("b")], [rec("c")]], fail_at={2}))

    assert result.status == "failed" and result.retryable
    # a loader's own exception text may quote source values: only the class and a fixed reason stored
    assert result.error == "RuntimeError: unexpected error"
    assert result.rows_received == 2 and result.rows_changed == 2
    assert world.batches[1]["status"] == "failed"
    assert world.batches[1]["error"] == "RuntimeError: unexpected error"
    assert world.cursor == "w0"
    assert world.events[-1] == "tx4:finish:failed"


async def test_naive_timestamps_are_rejected_not_fatal() -> None:
    world = World()
    n1 = SourceRecord("n1", {"v": 1}, source_updated_at=datetime(2026, 1, 1))
    n2 = SourceRecord("n2", {"seen": datetime(2026, 1, 1)}, source_updated_at=NOW)
    result = await run(world, PagedLoader([[rec("ok"), n1, n2]]))

    assert result.status == "succeeded"
    assert (result.rows_received, result.rows_changed, result.rows_rejected) == (3, 1, 2)
    assert [r.source_key for r in world.rejects] == ["n1", "n2"]
    assert all("naive" in r.reason for r in world.rejects)


async def test_non_utc_offset_is_converted_to_utc() -> None:
    world = World()
    plus2 = SourceRecord(
        "z",
        {"v": 1},
        source_updated_at=datetime(2026, 11, 27, 14, tzinfo=timezone(timedelta(hours=2))),
    )
    await run(world, PagedLoader([[plus2]]))
    stored = world.written[0].record.source_updated_at
    assert stored == datetime(2026, 11, 27, 12, tzinfo=UTC)
    assert stored is not None and stored.utcoffset() == timedelta(0)


async def test_invalid_keys_and_payloads_are_rejected() -> None:
    world = World()
    bad = [
        SourceRecord("", {"v": 1}),
        SourceRecord("k" * 600, {"v": 1}),
        SourceRecord("x", "no"),  # type: ignore[arg-type]
    ]
    result = await run(world, PagedLoader([bad]))
    assert result.rows_rejected == 3 and result.rows_changed == 0 and result.status == "succeeded"


async def test_poison_row_falls_back_to_per_row_savepoints() -> None:
    world = World()
    result = await run(world, PagedLoader([[rec("a"), rec("poison"), rec("b")]]))

    assert (result.rows_received, result.rows_changed, result.rows_rejected) == (3, 2, 1)
    assert [w.record.source_key for w in world.written] == ["a", "b"]
    assert [r.source_key for r in world.rejects] == ["poison"]
    assert world.rejects[0].reason == "Exception: database error"  # no server fields, no str(orig)
    assert "rollback_to_savepoint" in world.events
    assert world.events.count("tx2:reject:['poison']") == 1


async def test_non_row_database_error_fails_the_run_instead_of_rejecting_everything() -> None:
    world = World()
    result = await run(world, PagedLoader([[rec("a"), rec("down")]]))
    assert result.status == "failed" and world.rejects == []
    assert result.error == "Exception: database error"  # never the wrapped exception's own text


async def test_core_feed_skips_landing_but_still_has_a_batch_row() -> None:
    world = World(feed=CORE)
    loader = PagedLoader([[rec("e1"), rec("e2")]])
    loader.entity = "alert"
    result = await run(world, loader)

    assert result.status == "succeeded" and result.rows_changed == 2
    assert world.written == []
    assert "tx2:core:['e1', 'e2']" in world.events
    assert world.batches[1]["status"] == "succeeded"


async def test_page_larger_than_batch_size_is_split_inside_one_transaction() -> None:
    world = World()
    result = await run(world, PagedLoader([[rec(str(i)) for i in range(5)]]), batch_size=2)
    assert result.rows_changed == 5
    assert world.tx_count == 3  # start, ONE page transaction, finish


def test_an_unusable_reject_index_reaches_the_operator_and_is_not_retried() -> None:
    err = RejectIndexUnusableError(
        "landing.rejected_row_open_key_idx exists but is invalid: DROP INDEX x"
    )
    assert describe_error(err) == f"RejectIndexUnusableError: {err}"
    assert "DROP INDEX" in describe_error(err)
    assert _is_retryable(err) is False


def test_describe_error_is_single_line_truncated_and_uses_orig() -> None:
    err = IntegrityError("INSERT secret SQL", {"p": "secret"}, ValueError("line one\nline two"))
    assert describe_error(err) == "ValueError: database error"
    long = IntegrityError("INSERT", {}, FakePgError("x" * 2000, "23505"))
    assert len(describe_error(long)) == 500
    multi = IntegrityError("INSERT", {}, FakePgError("line one\nline two", "23505"))
    assert describe_error(multi) == "FakePgError [23505]: line one line two"


def test_describe_error_never_stores_the_text_of_a_wrapped_exception() -> None:
    wrapped = StatementError("boom", "INSERT ...", {"p": 1}, ValueError("bad value 'ACME secret'"))
    text = describe_error(wrapped)
    assert "ACME" not in text and "secret" not in text
    assert text == "ValueError: database error"


def test_describe_error_drops_the_message_of_a_data_exception() -> None:
    # SQLSTATE class 22 quotes the offending value in the primary message
    err = DataError("INSERT", {}, FakePgError('invalid input syntax for integer: "ACME"', "22P02"))
    text = describe_error(err)
    assert text == "FakePgError [22P02]: database error" and "ACME" not in text


def test_describe_error_keeps_the_primary_message_of_a_constraint_error() -> None:
    err = IntegrityError(
        "INSERT", {}, FakePgError('duplicate key value violates unique constraint "u_key"', "23505")
    )
    assert describe_error(err) == (
        'FakePgError [23505]: duplicate key value violates unique constraint "u_key"'
    )


def test_describe_error_keeps_sqlstate_for_database_errors() -> None:
    err = IntegrityError("INSERT", {}, FakePgError("no partition", "23514"))
    assert describe_error(err) == "FakePgError [23514]: no partition"


# ---- checkpoints: resume after a crash ----------------------------------------------------------


async def test_crash_after_page_two_resumes_at_page_three_without_duplicates() -> None:
    world = World()
    job = make_job()
    pages = [[rec("a")], [rec("b")], [rec("c")], [rec("d")]]

    first = await run(world, PagedLoader(pages, fail_at={2}), job)
    assert first.status == "failed"
    assert world.checkpoints[1] == Checkpoint("2", "w2", None, 2, 2)  # pages 1-2 committed
    assert [w.record.source_key for w in world.written] == ["a", "b"]
    assert world.cursor is None  # the live cursor moves only when the job completes

    second_loader = PagedLoader(pages)
    second = await run(world, second_loader, job)
    assert second.status == "succeeded"
    assert second_loader.seen[0].page_token == "2"  # resumed, not restarted
    assert second_loader.seen[0].progress_watermark == "w2"
    assert [w.record.source_key for w in world.written] == ["a", "b", "c", "d"]  # no duplicates
    assert world.cursor == "w4" and world.ended == ["succeeded"]
    assert [b for _, b in world.linked] == [1, 2]  # one load_batch per attempt, both linked


async def test_page_and_checkpoint_commit_in_the_same_transaction() -> None:
    """A crash while writing page 2 rolls back page 2's rows AND its checkpoint together."""
    world = World()
    result = await run(world, PagedLoader([[rec("a")], [rec("b"), rec("down")]]), make_job())

    assert result.status == "failed"
    assert world.checkpoints[1].pages_done == 1  # still page 1: page 2's checkpoint rolled back
    assert [w.record.source_key for w in world.written] == ["a"]
    assert "tx3:ROLLBACK" in world.events


async def test_hash_dedupe_is_the_safety_net_for_a_replayed_page() -> None:
    world = World()
    pages = [[rec("a")], [rec("b")]]
    await run(world, PagedLoader(pages), make_job())
    world.checkpoints.clear()  # lost checkpoint: the whole job replays
    world.cursor = None
    replay = await run(world, PagedLoader(pages), make_job())
    assert replay.rows_changed == 0
    assert [w.record.source_key for w in world.written] == ["a", "b"]


async def test_manual_start_watermark_overrides_the_cursor() -> None:
    world = World()
    world.cursor = "stored"
    loader = PagedLoader([[rec("a")]])
    await run(world, loader, make_job(start_watermark="rewind-to-here"))
    assert loader.seen[0].watermark == "rewind-to-here"


# ---- pause / cancel between pages ---------------------------------------------------------------


async def test_pause_between_pages_keeps_rows_and_resumes_in_a_new_batch() -> None:
    world = World()
    job = make_job()
    pages = [[rec("a")], [rec("b")], [rec("c")]]

    def request_pause(index: int, _ctx: Any) -> None:
        if index == 1:
            world.control_request = "pause"  # arrives while page 2 is being fetched

    paused = await run(world, PagedLoader(pages, on_fetch=request_pause), job)

    assert paused.status == "paused"
    assert [w.record.source_key for w in world.written] == ["a", "b"]  # in-flight page committed
    assert world.checkpoints[1] == Checkpoint("2", "w2", None, 2, 2)
    # batch closed 'stopped' (not a success) with the rows so far; watermark_to = the checkpoint
    assert world.batches[1]["status"] == "stopped" and world.batches[1]["watermark_to"] == "w2"
    assert world.batches[1]["received"] == 2
    assert world.ended == ["paused"] and world.cursor is None

    world.control_request = None  # resumed: the service re-queued it, a worker re-claimed it
    loader = PagedLoader(pages)
    resumed = await run(world, loader, job)
    assert resumed.status == "succeeded" and loader.seen[0].page_token == "2"
    assert world.batches[2]["status"] == "succeeded" and len(world.batches) == 2
    assert [w.record.source_key for w in world.written] == ["a", "b", "c"]
    assert world.cursor == "w3"


async def test_cancel_between_pages_stops_without_moving_the_cursor() -> None:
    world = World()
    world.cursor = "w0"

    def request_cancel(index: int, _ctx: Any) -> None:
        if index == 0:
            world.control_request = "cancel"

    result = await run(
        world, PagedLoader([[rec("a")], [rec("b")]], on_fetch=request_cancel), make_job()
    )
    assert result.status == "cancelled"
    assert [w.record.source_key for w in world.written] == ["a"]
    assert world.ended == ["cancelled"] and world.cursor == "w0"
    assert world.batches[1]["status"] == "stopped"  # a cancel is not a success either
    assert world.batches[1]["watermark_to"] is None


async def test_lost_lease_stops_quietly() -> None:
    world = World()
    world.job_owner = "someone-else"  # reclaimed after our lease expired
    result = await run(world, PagedLoader([[rec("a")], [rec("b")]]), make_job())
    assert result.status == "lost" and not result.retryable
    assert world.ended == [] and world.written == []
    assert world.batches == {}  # the verdict is read BEFORE a batch is opened


def test_control_verdict() -> None:
    assert control_verdict("running", "w1", "w1", None) == "continue"
    assert control_verdict("running", "w1", "w1", "pause") == "pause"
    assert control_verdict("running", "w1", "w1", "cancel") == "cancel"
    assert control_verdict("running", "w2", "w1", None) == "lost"
    assert control_verdict("queued", None, "w1", None) == "lost"


# ---- backfill -----------------------------------------------------------------------------------


def _backfill_job(days: int = 3) -> Any:
    return make_job("backfill", window_from=START, window_to=START + days * DAY)


async def test_backfill_walks_the_window_in_chunks_and_never_moves_the_cursor() -> None:
    world = World()
    world.cursor = "live"
    loader = WindowedLoader()
    result = await run(world, loader, _backfill_job(3))

    assert result.status == "succeeded"
    windows = [(c.window_from, c.window_to) for c in loader.seen]
    assert windows == [(START + i * DAY, START + (i + 1) * DAY) for i in range(3)]
    assert world.batches[1]["load_kind"] == "backfill"
    assert world.cursor == "live"  # backfill leaves the live cursor alone
    assert world.checkpoints[1].window_cursor == START + 3 * DAY


async def test_page_cap_is_per_backfill_chunk_not_per_run() -> None:
    """An 800-day backfill of 1-day chunks of a few pages must not fail at the cap just because the
    total is large: the count restarts when the next window begins."""
    world = World()
    loader = WindowedLoader(pages_per_window=3)
    result = await run_job(
        loader, _backfill_job(6), world.uow(), SESSION, max_pages=3
    )  # 6 chunks x 3 pages = 18 pages in all, never more than 3 in one chunk
    assert result.status == "succeeded" and len(loader.seen) == 18


async def test_page_cap_still_stops_one_endless_backfill_chunk() -> None:
    world = World()
    result = await run_job(
        WindowedLoader(pages_per_window=10**6), _backfill_job(2), world.uow(), SESSION, max_pages=4
    )
    assert result.status == "failed" and not result.retryable
    assert "4 pages in one backfill chunk" in str(result.error)


async def test_backfill_last_chunk_is_clipped_to_the_window() -> None:
    world = World()
    loader = WindowedLoader()
    end = START + timedelta(days=1, hours=6)
    await run(world, loader, make_job("backfill", window_from=START, window_to=end))
    assert [c.window_to for c in loader.seen] == [START + DAY, end]


async def test_backfill_pause_and_resume_continue_at_the_chunk() -> None:
    world = World()
    job = _backfill_job(3)

    def pause_during_day_two(_i: int, ctx: Any) -> None:
        if ctx.window_from == START + DAY:
            world.control_request = "pause"

    paused = await run(world, WindowedLoader(on_fetch=pause_during_day_two), job)
    assert paused.status == "paused"
    assert world.checkpoints[1].window_cursor == START + 2 * DAY  # day 2 done, day 3 not started

    world.control_request = None
    loader = WindowedLoader()
    resumed = await run(world, loader, job)
    assert resumed.status == "succeeded"
    assert [c.window_from for c in loader.seen] == [START + 2 * DAY]  # only the remaining chunk
    assert sorted(w.record.source_key for w in world.written) == ["01-0", "02-0", "03-0"]


async def test_backfill_resumes_inside_a_multi_page_chunk() -> None:
    world = World()
    job = _backfill_job(2)

    def crash_on_second_page_of_day_one(page: int, ctx: Any) -> None:
        if page == 1 and ctx.window_from == START:
            raise RuntimeError("boom")

    crashed = await run(
        world, WindowedLoader(pages_per_window=2, on_fetch=crash_on_second_page_of_day_one), job
    )
    assert crashed.status == "failed"
    assert world.checkpoints[1].page_token == "1" and world.checkpoints[1].window_cursor == START

    loader = WindowedLoader(pages_per_window=2)
    await run(world, loader, job)
    assert (loader.seen[0].window_from, loader.seen[0].page_token) == (START, "1")
    assert sorted(w.record.source_key for w in world.written) == ["01-0", "01-1", "02-0", "02-1"]


async def test_backfill_without_a_window_is_refused() -> None:
    with pytest.raises(ValueError, match="window"):
        await run(World(), WindowedLoader(), make_job("backfill"))


# ---- shadow -------------------------------------------------------------------------------------


async def test_shadow_writes_only_hashes_and_no_batch_or_cursor() -> None:
    world = World()
    world.cursor = "live"
    result = await run(world, PagedLoader([[rec("a", v=1), rec("b", v=2)]]), make_job("shadow"))

    assert result.status == "succeeded" and result.load_batch_id is None
    assert world.written == [] and world.batches == {} and world.rejects == []
    assert world.cursor == "live"
    assert [s.record.source_key for s in world.shadow] == ["a", "b"]
    assert world.shadow[0].payload_hash == payload_hash({"v": 1})
    assert world.shadow[0].projection_hash == payload_hash({"v": 1})  # loader declares a projection
    assert world.ended == ["succeeded"]


async def test_shadow_run_ensures_its_partition_in_its_own_transaction_before_the_first_page() -> (
    None
):
    world = World()
    result = await run(world, PagedLoader([[rec("a")], [rec("b")]]), make_job("shadow", job_id=41))
    assert result.status == "succeeded"
    assert world.shadow_partitions == [41]  # once, not per page
    events = world.events
    ensure = next(i for i, e in enumerate(events) if e.endswith(":ensure_shadow_partition:41"))
    first_page = next(i for i, e in enumerate(events) if e.endswith(":shadow:['a']"))
    assert ensure < first_page
    assert events[ensure].split(":")[0] != events[first_page].split(":")[0]  # its own transaction
    # a delta run needs no partition
    other = World()
    await run(other, PagedLoader([[rec("a")]]), make_job("scheduled"))
    assert other.shadow_partitions == []


async def test_a_lock_timeout_ensuring_the_partition_is_a_deferral_not_an_escape() -> None:
    """N3: the ensure sits inside the run's error handling. A lock timeout (55P03, a purge's DETACH
    holds the parent) returns a retryable, deferred result (the worker requeues without an attempt);
    the job is not failed; any other ensure failure is an ordinary retryable failure. Neither
    escapes run_job."""
    from sqlalchemy.exc import OperationalError

    from tests.unit.fakes import FakePgError

    world = World()
    world.ensure_error = OperationalError("SELECT", {}, FakePgError("lock timeout", "55P03"))
    loader = PagedLoader([[rec("a")]])
    from structlog.testing import capture_logs

    with capture_logs() as events:
        result = await run(world, loader, make_job("shadow", job_id=43))
    assert result.status == "failed" and result.retryable and result.deferred
    (deferred_ev,) = [e for e in events if e["event"] in ("load_deferred", "load_failed")]
    assert deferred_ev["event"] == "load_deferred" and deferred_ev["log_level"] == "warning"
    assert deferred_ev["outcome"] == "cancelled" and "exc_info" not in deferred_ev
    assert result.error is not None and "busy" in result.error
    assert world.failed_jobs == [] and world.ended == [] and world.shadow == []

    other = World()
    other.ensure_error = OperationalError("SELECT", {}, FakePgError("connection lost", "08006"))
    result = await run(other, PagedLoader([[rec("a")]]), make_job("shadow", job_id=44))
    assert result.status == "failed" and result.retryable and not result.deferred


async def test_a_shadow_write_without_its_partition_fails_the_run_instead_of_vanishing() -> None:
    """The fake refuses a shadow write (SQLSTATE 23514, no constraint name) when no partition was
    ensured, like the database; the run fails (and is retried, which ensures the partition again)."""
    world = World()

    class NoEnsure(list[int]):
        def append(self, item: int) -> None:  # the ensure step does nothing
            return None

    world.shadow_partitions = NoEnsure()
    result = await run(world, PagedLoader([[rec("a"), rec("b")]]), make_job("shadow", job_id=42))
    assert result.status == "failed" and "23514" in str(result.error)
    assert world.shadow == []


async def test_shadow_counts_but_does_not_store_rejects() -> None:
    world = World()
    bad = SourceRecord("n", {"v": 1}, source_updated_at=datetime(2026, 1, 1))
    result = await run(world, PagedLoader([[rec("a"), bad]]), make_job("shadow"))
    assert result.rows_rejected == 1 and len(world.shadow) == 1 and world.rejects == []


async def test_run_loader_without_a_job_wires_up_the_same_path() -> None:
    world = World()
    result = await run_loader(PagedLoader([[rec("a")]]), unit_of_work=world.uow(), session=SESSION)
    assert result.status == "succeeded" and world.cursor == "w1"


# ---- wave 4: stopped runs, per-chunk batches, lease, paging guards, bisection, redaction -------------


async def test_backfill_opens_one_batch_per_chunk_each_linked_in_order() -> None:
    world = World()
    result = await run(world, WindowedLoader(), _backfill_job(3))

    assert result.status == "succeeded" and result.rows_received == 3
    assert sorted(world.batches) == [1, 2, 3]
    assert [b["status"] for b in world.batches.values()] == ["succeeded"] * 3
    assert [b["received"] for b in world.batches.values()] == [1, 1, 1]  # each chunk's own rows
    assert world.linked == [(1, 1), (1, 2), (1, 3)]
    assert result.load_batch_id == 3
    # the chunk batch closes in the SAME transaction as the chunk's last page, which opens the next
    assert world.events[:5] == [
        "tx1:start_batch:backfill",
        "tx2:write:['01-0']",
        "tx2:checkpoint:1",
        "tx2:finish:succeeded",
        "tx2:start_batch:backfill",
    ]


async def test_backfill_pause_at_a_chunk_boundary_leaves_the_open_batch_stopped() -> None:
    world = World()

    def pause_on_day_two(_i: int, ctx: Any) -> None:
        if ctx.window_from == START + DAY:
            world.control_request = "pause"

    result = await run(world, WindowedLoader(on_fetch=pause_on_day_two), _backfill_job(3), 100)
    assert result.status == "paused"
    assert [b["status"] for b in world.batches.values()] == ["succeeded", "stopped"]


async def test_lost_lease_mid_run_closes_our_batch_failed() -> None:
    world = World()

    def reclaimed(index: int, _ctx: Any) -> None:
        if index == 1:
            world.job_owner = "someone-else"  # lost while page 2 is being fetched

    result = await run(
        world, PagedLoader([[rec("a")], [rec("b")], [rec("c")]], on_fetch=reclaimed), make_job()
    )
    assert result.status == "lost" and not result.retryable
    assert [w.record.source_key for w in world.written] == ["a"]  # nothing of page 2
    assert world.batches[1]["status"] == "failed" and world.batches[1]["error"] == "lease lost"
    assert world.ended == [] and world.cursor is None


async def test_lease_lost_before_the_finish_transaction_skips_batch_cursor_and_job_end() -> None:
    world = World()

    def lose_at_finish(read_number: int) -> None:
        if read_number == 3:  # reads: start, page 1, finish
            world.job_owner = "someone-else"

    world.on_control_read = lose_at_finish
    result = await run(world, PagedLoader([[rec("a")]]), make_job())

    assert result.status == "lost"
    assert world.cursor is None and world.ended == []  # not ours to write
    assert world.batches[1]["status"] == "failed" and world.batches[1]["error"] == "lease lost"


async def test_one_control_read_per_page_transaction() -> None:
    world = World()
    await run(world, PagedLoader([[rec("a")], [rec("b")], [rec("c")]]), make_job())
    # tx1 start, tx2..tx4 one per page, tx5 finish: never two reads in one transaction
    assert world.control_reads == [1, 2, 3, 4, 5]


@pytest.mark.parametrize("exc", [KeyboardInterrupt(), asyncio.CancelledError()])
@pytest.mark.parametrize("with_job", [True, False])
async def test_interruption_closes_the_open_batch_and_reraises(
    exc: BaseException, with_job: bool
) -> None:
    world = World()

    def interrupt(index: int, _ctx: Any) -> None:
        if index == 1:
            raise exc

    loader = PagedLoader([[rec("a")], [rec("b")]], on_fetch=interrupt)
    with pytest.raises(type(exc)):
        await run(world, loader, make_job() if with_job else None)

    if isinstance(exc, asyncio.CancelledError):
        # a shutdown / cancel is not a failure of the feed: 'stopped' (v_feed_health.consecutive_failures)
        assert world.batches[1]["status"] == "stopped"
        assert world.batches[1]["error"] == "run cancelled"
    else:
        assert world.batches[1]["status"] == "failed"
        assert world.batches[1]["error"] == f"{type(exc).__name__}: run interrupted"
    assert world.batches[1]["received"] == 1
    assert world.ended == []  # the job is not ended by us: its lease will expire and be reclaimed


async def test_same_next_page_token_fails_the_job_non_retryably() -> None:
    world = World()

    class Looping(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            self.seen.append(ctx)
            return Page([rec(f"k{len(self.seen)}")], next_page_token="same", watermark="w")

    result = await run(world, Looping([]), make_job())
    assert result.status == "failed" and not result.retryable
    assert "same next_page_token" in str(result.error)
    assert world.batches[1]["status"] == "failed"
    assert world.cursor is None


async def test_page_cap_counts_empty_pages_with_a_next_token() -> None:
    world = World()

    class Endless(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            self.seen.append(ctx)
            return Page([], next_page_token=str(len(self.seen)))  # never ends, never has records

    loader = Endless([])
    result = await run_job(loader, make_job(), world.uow(), SESSION, max_pages=5)
    assert result.status == "failed" and not result.retryable
    assert "5 pages" in str(result.error)
    assert len(loader.seen) == 5  # a sixth page was never fetched


async def test_page_cap_does_not_trip_a_source_that_ends_exactly_on_the_cap() -> None:
    world = World()
    pages = [[rec("a")], [rec("b")], [rec("c")]]
    result = await run_job(PagedLoader(pages), make_job(), world.uow(), SESSION, max_pages=3)
    assert result.status == "succeeded"


async def test_pause_requested_during_the_last_page_still_succeeds() -> None:
    world = World()

    def request_pause(index: int, _ctx: Any) -> None:
        if index == 1:  # the last page of two
            world.control_request = "pause"

    result = await run(
        world, PagedLoader([[rec("a")], [rec("b")]], on_fetch=request_pause), make_job()
    )
    assert result.status == "succeeded"
    assert world.batches[1]["status"] == "succeeded"
    assert world.ended == ["succeeded"] and world.cursor == "w2"
    # the run finished first: the request never took effect, and the control log says so
    assert world.dropped == [(1, "pause", "op")] and world.honoured == []


async def test_cancel_requested_during_the_last_page_still_succeeds() -> None:
    world = World()

    def request_cancel(_i: int, _ctx: Any) -> None:
        world.control_request = "cancel"

    result = await run(world, PagedLoader([[rec("a")]], on_fetch=request_cancel), make_job())
    assert result.status == "succeeded" and world.cursor == "w1"
    assert world.dropped == [(1, "cancel", "op")] and world.honoured == []


async def test_resume_after_a_crash_between_the_last_page_and_the_finish_does_not_refetch() -> None:
    world = World()
    # state a crashed run leaves: the last page committed (no next token), the job not yet finished
    world.checkpoints[1] = Checkpoint(None, "w4", None, 4, 4)
    loader = PagedLoader([[rec("never")]])

    result = await run(world, loader, make_job())

    assert result.status == "succeeded" and loader.seen == []
    assert world.cursor == "w4" and world.ended == ["succeeded"]
    assert world.batches[1]["status"] == "succeeded" and world.batches[1]["watermark_to"] == "w4"


async def test_pause_requested_at_the_start_opens_no_batch_and_pauses() -> None:
    world = World()
    world.control_request = "pause"
    loader = PagedLoader([[rec("a")]])
    result = await run(world, loader, make_job())
    assert result.status == "paused" and loader.seen == [] and world.batches == {}
    assert world.ended == ["paused"]


async def test_bisection_finds_one_bad_row_in_logarithmic_writes() -> None:
    world = World()
    rows = [rec(f"k{i}") for i in range(63)]
    rows.insert(40, rec("poison"))  # 64 rows
    result = await run(world, PagedLoader([rows]))

    assert (result.rows_changed, result.rows_rejected) == (63, 1)
    assert [r.source_key for r in world.rejects] == ["poison"]
    assert len(world.written) == 63
    # per-row fallback needed 65 writes; halving needs 2*log2(64)+1 = 13 at most
    assert world.write_calls <= 13


async def test_several_bad_rows_are_all_rejected_with_one_reject_insert() -> None:
    world = World()
    rows = [rec("a"), rec("poison"), rec("b"), rec("poison"), rec("c")]
    result = await run(world, PagedLoader([rows]))
    assert (result.rows_changed, result.rows_rejected) == (3, 2)
    assert sum(1 for e in world.events if ":reject:" in e) == 1  # one multi-row insert


async def test_a_missing_partition_fails_the_run_non_retryably_before_bisecting() -> None:
    world = World()
    world.fail_keys = {"a": "23514", "b": "23514", "c": "23514"}
    result = await run(world, PagedLoader([[rec("a"), rec("b"), rec("c")]]))

    assert result.status == "failed" and not result.retryable  # the same write would fail again
    assert "23514" in str(result.error) and "systemic" in str(result.error)
    assert world.rejects == [] and world.written == []
    assert world.write_calls == 1  # the whole-chunk attempt was the probe: no bisecting
    assert world.batches[1]["status"] == "failed"


async def test_a_missing_partition_is_systemic_even_for_a_single_row() -> None:
    """The last chunk of a page can hold one valid row: it must not be silently rejected (and the
    cursor advanced) because the 'every row failed' rule needs two."""
    world = World()
    world.fail_keys = {"a": "23514"}
    result = await run(world, PagedLoader([[rec("a")]]))
    assert result.status == "failed" and not result.retryable
    assert world.rejects == []


async def test_a_core_row_without_a_partition_is_its_own_reject() -> None:
    """The core writer routes each row by its own timestamp: one row outside the partitions is that
    row's value (rejected, the rest lands), not a systemic refusal that stops the run."""
    world = World(feed=FeedInfo(1, 10, "account", "core", True, None))
    world.fail_keys = {"a": "23514"}
    result = await run(world, PagedLoader([[rec("a"), rec("b")]]))
    assert result.status == "succeeded" and result.rows_rejected == 1
    assert [r.source_key for r in world.rejects] == ["a"]


async def test_a_check_constraint_violation_of_one_row_is_a_reject() -> None:
    world = World()
    world.fail_keys = {"a": "23514/some_check"}  # 23514 WITH a constraint name: the row's own
    result = await run(world, PagedLoader([[rec("a")]]))
    assert result.status == "succeeded" and result.rows_rejected == 1


@pytest.mark.parametrize("sqlstate", ["22P05", "22P02", "22021"])
async def test_class_22_value_errors_are_row_errors_even_when_every_row_has_them(
    sqlstate: str,
) -> None:
    """A last chunk of two rows that both carry a NUL / bad escape in a payload string is two bad
    rows, not a broken database: the run succeeds and the rows are rejected."""
    world = World()
    world.fail_keys = {"a": sqlstate, "b": sqlstate}
    result = await run(world, PagedLoader([[rec("a"), rec("b")]]))
    assert result.status == "succeeded" and result.rows_rejected == 2


async def test_every_row_failing_with_one_other_sqlstate_is_systemic_and_non_retryable() -> None:
    world = World()
    world.fail_keys = {"a": "23505", "b": "23505", "c": "23505"}
    result = await run(world, PagedLoader([[rec("a"), rec("b"), rec("c")]]))
    assert result.status == "failed" and not result.retryable
    assert "23505" in str(result.error) and "systemic" in str(result.error)
    assert world.rejects == [] and world.written == []


async def test_rows_failing_with_different_sqlstates_are_rejected() -> None:
    world = World()
    world.fail_keys = {"a": "23505", "b": "22021"}
    result = await run(world, PagedLoader([[rec("a"), rec("b")]]))
    assert result.status == "succeeded" and result.rows_rejected == 2


async def test_a_unicode_encode_error_from_the_driver_is_a_row_error() -> None:
    world = World()
    world.fail_keys = {"a": "ENCODE"}  # the fake raises UnicodeEncodeError, as psycopg does
    result = await run(world, PagedLoader([[rec("ok"), rec("a")]]))
    assert result.status == "succeeded" and result.rows_rejected == 1
    assert [w.record.source_key for w in world.written] == ["ok"]


async def test_a_lone_surrogate_in_a_source_key_is_rejected_by_prepare_row_and_not_seen() -> None:
    from cem.ingestion.runner import _seen_keys

    with pytest.raises(ValueError, match="UTF-8"):
        prepare_row(SourceRecord("a\ud83d", {"v": 1}))
    page = Page([rec("ok"), rec("bad\ud83d")], rejects=[SourceReject("also\ud83dbad", "x")])
    assert _seen_keys(page) == ["ok"]


async def test_nul_in_a_source_key_is_rejected_by_prepare_row_and_in_shadow() -> None:
    with pytest.raises(ValueError, match="NUL"):
        prepare_row(SourceRecord("ab\x00c", {"v": 1}))

    world = World()
    result = await run(world, PagedLoader([[rec("ok"), rec("bad\x00key")]]), make_job("shadow"))
    assert result.rows_rejected == 1 and [s.record.source_key for s in world.shadow] == ["ok"]

    world = World()
    result = await run(world, PagedLoader([[rec("ok"), rec("bad\x00key")]]))
    assert (result.rows_changed, result.rows_rejected) == (1, 1)
    assert "NUL" in world.rejects[0].reason


async def test_unsupported_payload_types_are_rejected_not_stringified() -> None:
    world = World()
    bad = [
        SourceRecord("set", {"v": {1, 2}}),
        SourceRecord("bytes", {"v": b"x"}),
        SourceRecord("obj", {"v": object()}),
    ]
    result = await run(world, PagedLoader([[rec("ok"), *bad]]))
    assert (result.rows_changed, result.rows_rejected) == (1, 3)
    assert all("unsupported type" in r.reason for r in world.rejects)
    assert "0x" not in "".join(r.reason for r in world.rejects)  # no object address leaks


async def test_loader_rejects_are_stored_and_counted() -> None:
    world = World()

    class Rejecting(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            return Page([rec("a")], rejects=[SourceReject("x1", "item has an invalid value")])

    result = await run(world, Rejecting([]))
    assert (result.rows_received, result.rows_changed, result.rows_rejected) == (2, 1, 1)
    assert [(r.source_key, r.reason) for r in world.rejects] == [
        ("x1", "item has an invalid value")
    ]


async def test_prepare_rows_yields_to_the_event_loop_between_chunks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    yields: list[float] = []
    real_sleep = asyncio.sleep

    async def spy(delay: float) -> None:
        yields.append(delay)
        await real_sleep(delay)

    monkeypatch.setattr("cem.ingestion.runner.asyncio.sleep", spy)
    valid, bad = await prepare_rows([rec(f"k{i}") for i in range(250)])
    assert len(valid) == 250 and bad == []
    assert yields == [0, 0]  # after record 100 and after record 200


# ---- error text redaction ------------------------------------------------------------------------

SECRET_URL = "https://user:hunter2@api.example.com:8443/v1/items?api_key=SECRET&page=2#frag"


def _status_error() -> httpx.HTTPStatusError:
    request = httpx.Request("GET", SECRET_URL)
    return httpx.HTTPStatusError(
        "boom", request=request, response=httpx.Response(503, request=request)
    )


def test_http_status_error_never_stores_the_query_or_userinfo() -> None:
    text = describe_error(_status_error())
    assert text == "HTTPStatusError: 503 GET https://api.example.com:8443/v1/items"
    for leak in ("SECRET", "hunter2", "user", "api_key", "page=2", "frag"):
        assert leak not in text


def test_request_error_stores_class_and_host_only() -> None:
    err = httpx.ConnectError(
        "all failed for ?token=SECRET", request=httpx.Request("GET", SECRET_URL)
    )
    text = describe_error(err)
    assert text == "ConnectError: host api.example.com"
    assert "SECRET" not in text and "hunter2" not in text
    assert describe_error(httpx.ConnectError("no request")) == "ConnectError: host unknown"


def test_a_value_error_quoting_a_source_value_is_not_stored() -> None:
    text = describe_error(ValueError("Invalid isoformat string: 'SECRET-VALUE'"))
    assert text == "ValueError: invalid value in source record"
    assert describe_error(KeyError("SECRET-VALUE")) == "KeyError: invalid value in source record"
    assert describe_error(RuntimeError("token=SECRET")) == "RuntimeError: unexpected error"
    assert describe_error(KeyboardInterrupt()) == "KeyboardInterrupt: run interrupted"


def test_framework_errors_keep_their_message() -> None:
    assert describe_error(FeedDisabledError("feed a/b is off or retired")) == (
        "FeedDisabledError: feed a/b is off or retired"
    )


async def test_a_failed_run_stores_no_secret_in_the_batch_or_the_result() -> None:
    world = World()

    class Exploding(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            raise _status_error()

    result = await run(world, Exploding([]), make_job())
    stored = f"{result.error}|{world.batches[1]['error']}"
    assert "HTTPStatusError: 503 GET https://api.example.com:8443/v1/items" in stored
    for leak in ("SECRET", "hunter2", "api_key"):
        assert leak not in stored

    world = World()

    class Quoting(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            raise ValueError("bad value 'SECRET-VALUE'")

    result = await run(world, Quoting([]))
    assert "SECRET" not in f"{result.error}|{world.batches[1]['error']}"


# ---- full_compare -----------------------------------------------------------------------------------


class FcLoader(PagedLoader):
    load_kind = "full_compare"


def fc_world(n: int = 10) -> World:
    world = World()
    world.current = {f"k{i:02d}": (payload_hash({"v": 1}), False) for i in range(n)}
    return world


def keys(lo: int, hi: int) -> list[Any]:
    return [rec(f"k{i:02d}") for i in range(lo, hi)]


def fc_settings(monkeypatch: pytest.MonkeyPatch, **update: Any) -> None:
    patched = get_settings().model_copy(
        update={"ingest_full_compare_max_delete_ratio": 1.0, **update}
    )
    monkeypatch.setattr(runner_mod, "get_settings", lambda: patched)


async def test_full_compare_direct_run_is_refused_before_anything_is_written() -> None:
    world = fc_world()
    loader = FcLoader([keys(0, 3)])
    with pytest.raises(InvalidJobRequestError, match="cem ingest start"):
        await run(world, loader)
    assert world.batches == {} and loader.seen == [] and world.events == []


async def test_full_compare_backfill_job_is_a_plain_backfill() -> None:
    world = fc_world()

    class FcWindowed(WindowedLoader):
        load_kind = "full_compare"

    job = make_job("backfill", window_from=START, window_to=START + DAY)
    result = await run(world, FcWindowed(), job)
    assert result.status == "succeeded"
    assert world.fc == {} and world.seen == {} and world.swept == []
    assert world.batches[1]["load_kind"] == "backfill"


async def test_full_compare_records_every_key_the_source_returned() -> None:
    world = World()
    gone = SourceRecord("b", {"v": 1}, is_deleted=True, source_updated_at=NOW)
    naive = SourceRecord("c", {"v": 1}, source_updated_at=datetime(2026, 1, 1))  # rejected
    nul = SourceRecord("x\x00y", {"v": 1}, source_updated_at=NOW)  # rejected, not recordable

    class Rejecting(FcLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            return Page(
                [rec("a"), gone, naive, nul],
                None,
                "w",
                [SourceReject("r", "bad"), SourceReject(None, "bad")],
            )

    result = await run(world, Rejecting([]), make_job())
    assert result.status == "succeeded"
    assert world.seen_added == [["a", "b", "c", "r"]]
    assert world.fc[1]["seen_count"] == 4 and world.fc[1]["phase"] == "done"


async def test_full_compare_marks_missing_keys_after_the_last_page_and_finishes() -> None:
    world = fc_world()
    result = await run(world, FcLoader([keys(0, 5), keys(5, 8)]), make_job())
    assert (result.status, result.rows_received, result.rows_changed) == ("succeeded", 8, 2)
    assert world.swept == ["k08", "k09"]
    assert world.fc[1]["phase"] == "done" and world.fc[1]["deleted_count"] == 2
    assert world.batches[1]["status"] == "succeeded" and world.batches[1]["changed"] == 2
    assert world.cursor == "w2" and world.ended == ["succeeded"]
    # the sweep is after the last page, the finish after the sweep
    assert world.events.index("tx2:checkpoint:1") < world.events.index("tx3:checkpoint:2")
    assert world.events[-2:] == ["tx6:finish:succeeded", "tx6:cursor:w2"] or world.events[
        -3
    ].endswith("finish:succeeded")


async def test_full_compare_over_the_ratio_fails_non_retryably_and_marks_nothing() -> None:
    world = fc_world()
    result = await run(world, FcLoader([keys(0, 1)]), make_job())  # 9 of 10 missing
    assert result.status == "failed" and not result.retryable
    assert result.error == (
        "RunAbortedError: full_compare would mark 9 of 10 live records deleted (90.0%), "
        "above the limit of 20%; nothing was marked"
    )
    assert world.swept == [] and world.sweep_slices == 0
    assert world.batches[1]["status"] == "failed"
    # not left running: ended through JobStore.fail (counts the attempt), not end_job
    assert world.ended == [] and [f[:2] for f in world.failed_jobs] == [(1, "w1")]
    assert world.cursor is None
    # a refused pass never commits phase 'sweep': it keeps 'paging' with its counts stored
    assert "sweep" not in world.phases
    assert (world.fc[1]["phase"], world.fc[1]["live_count"], world.fc[1]["candidate_count"]) == (
        "paging", 10, 9,
    )  # fmt: skip


async def test_full_compare_empty_source_with_a_non_empty_feed_fails() -> None:
    world = fc_world()
    result = await run(world, FcLoader([[]]), make_job())
    assert result.status == "failed" and not result.retryable
    assert "no records from the source but 10 live records exist" in str(result.error)
    assert world.swept == []


async def test_full_compare_with_nothing_missing_goes_straight_to_done() -> None:
    world = fc_world(3)
    result = await run(world, FcLoader([keys(0, 3)]), make_job())
    assert (result.status, result.rows_changed) == ("succeeded", 0)
    assert world.sweep_slices == 0 and world.fc[1]["phase"] == "done"


def stop_at_read(world: World, read: int, how: str) -> None:
    def hook(n: int) -> None:
        if n == read:
            if how == "lost":
                world.job_status = "queued"
            else:
                world.control_request = how

    world.on_control_read = hook


@pytest.mark.parametrize(
    ("how", "status"), [("pause", "paused"), ("cancel", "cancelled"), ("lost", "lost")]
)
async def test_full_compare_honours_pause_cancel_and_lost_between_sweep_slices(
    monkeypatch: pytest.MonkeyPatch, how: str, status: str
) -> None:
    fc_settings(monkeypatch, ingest_full_compare_sweep_batch=2)
    world = fc_world()
    # control reads: 1 start, 2 the page, 3-8 the six candidate slices (10 keys in slices of 2, then
    # an empty one), 9 sweep slice one, 10 sweep slice two
    stop_at_read(world, 10, how)
    result = await run(world, FcLoader([keys(0, 4)]), make_job())
    assert result.status == status and world.sweep_slices == 1  # no slice after the request
    assert world.swept == []  # slice one covered k00,k01: nothing missing there
    assert world.fc[1]["phase"] == "sweep" and world.fc[1]["sweep_after_key"] == "k01"
    assert world.batches[1]["status"] == ("failed" if how == "lost" else "stopped")


async def test_full_compare_pause_resumes_the_sweep_without_fetching_and_totals_are_exact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fc_settings(monkeypatch, ingest_full_compare_sweep_batch=2)
    world = fc_world()
    stop_at_read(world, 11, "pause")  # after sweep slices one and two (k00..k03)
    first = await run(world, FcLoader([keys(0, 3)]), make_job())
    assert first.status == "paused" and world.swept == ["k03"]

    world.control_request = None
    world.on_control_read = None
    loader = FcLoader([keys(0, 3)])
    second = await run(world, loader, make_job())
    assert second.status == "succeeded" and loader.seen == []  # no page fetched again
    assert world.swept == [f"k{i:02d}" for i in range(3, 10)]
    assert first.rows_changed + second.rows_changed == 7 == world.fc[1]["deleted_count"]
    assert [b["status"] for b in world.batches.values()] == ["stopped", "succeeded"]


async def test_full_compare_restarts_when_the_seen_keys_are_gone_after_the_last_page() -> None:
    world = fc_world()

    def lose_seen(n: int) -> None:
        if n == 3:  # the candidates transaction
            world.seen[1].clear()

    world.on_control_read = lose_seen
    loader = FcLoader([keys(0, 5), keys(5, 10)])
    result = await run(world, loader, make_job())
    assert result.status == "succeeded" and result.rows_changed == 0
    assert [c.page_token for c in loader.seen] == [None, "1", None, "1"]  # paged again from page 1
    assert world.fc[1]["restarts"] == 1 and world.fc[1]["seen_count"] == 10
    assert world.swept == []  # nothing was wrongly marked


async def test_full_compare_second_loss_in_one_run_fails_retryably() -> None:
    world = fc_world()

    def lose_seen(n: int) -> None:
        if n in (3, 8):  # 3: after the first pass's pages; 8: during the second pass's pages
            world.seen[1].clear()

    world.on_control_read = lose_seen
    result = await run(world, FcLoader([keys(0, 5), keys(5, 10)]), make_job())
    assert result.status == "failed" and result.retryable
    assert "lost again" in str(result.error) and world.swept == []


async def test_full_compare_start_detects_lost_seen_keys_and_restarts_from_page_one() -> None:
    world = fc_world()
    world.fc[1] = {"started_at": NOW, "phase": "paging", "seen_count": 5, "live_count": None,
                   "candidate_count": None, "deleted_count": 0, "sweep_after_key": None,
                   "restarts": 0}  # fmt: skip
    world.checkpoints[1] = Checkpoint(page_token="1", watermark="w1", pages_done=1, rows_done=5)
    loader = FcLoader([keys(0, 5), keys(5, 10)])
    result = await run(world, loader, make_job())
    assert result.status == "succeeded"
    assert loader.seen[0].page_token is None and loader.seen[0].progress_watermark is None
    assert world.fc[1]["restarts"] == 1 and world.swept == []


async def test_full_compare_done_state_goes_straight_to_the_finish() -> None:
    world = fc_world()
    world.fc[1] = {"started_at": NOW, "phase": "done", "seen_count": 0, "live_count": 10,
                   "candidate_count": 0, "deleted_count": 0, "sweep_after_key": None,
                   "restarts": 0}  # fmt: skip
    world.checkpoints[1] = Checkpoint(watermark="w9", pages_done=2, rows_done=9)
    world.control_request = "pause"  # arrived too late: everything is done
    loader = FcLoader([keys(0, 5)])
    result = await run(world, loader, make_job(control_request="pause"))
    assert result.status == "succeeded" and loader.seen == [] and world.sweep_slices == 0
    assert world.cursor == "w9"


async def test_a_non_retryable_failure_ends_the_job_as_failed() -> None:
    world = World()

    class Looping(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            self.seen.append(ctx)
            return Page([rec("k")], next_page_token="same", watermark="w")

    result = await run(world, Looping([]), make_job())
    assert result.status == "failed" and not result.retryable
    assert world.ended == [] and world.failed_jobs == [(1, "w1", result.error)]


async def test_a_non_retryable_failure_the_fence_refused_is_a_lost_run() -> None:
    world = World()
    world.fail_refused = True

    class Looping(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            return Page([rec("k")], next_page_token="same", watermark="w")

    result = await run(world, Looping([]), make_job())
    assert result.status == "lost" and result.write_lost and not result.retryable
    assert world.failed_jobs == []


# ---- full_compare cold-review fixes (A1-A11), job control log and logging events (B) -----------------


async def test_the_sweep_gets_the_ratio_and_always_allow_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from decimal import Decimal

    fc_settings(
        monkeypatch, ingest_full_compare_max_delete_ratio=0.5, ingest_full_compare_always_allow=3
    )
    world = fc_world()
    result = await run(world, FcLoader([keys(0, 7)]), make_job())  # 3 of 10 missing
    assert result.status == "succeeded" and world.swept == ["k07", "k08", "k09"]
    assert world.sweep_args == [(Decimal("0.5"), 3)]


async def test_cf001_in_a_sweep_slice_restarts_the_pass_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fc_settings(monkeypatch)
    world = fc_world()
    world.sweep_fail = {1: "CF001"}
    loader = FcLoader([keys(0, 3), keys(3, 6)])  # k06..k09 are missing
    result = await run(world, loader, make_job())
    assert result.status == "succeeded" and world.fc[1]["restarts"] == 1
    assert [c.page_token for c in loader.seen] == [None, "1", None, "1"]
    assert world.swept == ["k06", "k07", "k08", "k09"]  # marked once, by the second pass
    # the abandoned pass's counts stay on a closed 'stopped' segment; the new pass has its own
    assert [b["status"] for b in world.batches.values()] == ["stopped", "succeeded"]
    assert world.batches[1]["received"] == 6 and world.batches[2]["received"] == 6
    assert world.batches[2]["changed"] == 4 and len(world.linked) == 2


async def test_a_second_cf001_in_one_run_fails_retryably(monkeypatch: pytest.MonkeyPatch) -> None:
    fc_settings(monkeypatch)
    world = fc_world()
    world.sweep_fail = {1: "CF001", 2: "CF001"}
    result = await run(world, FcLoader([keys(0, 3), keys(3, 6)]), make_job())
    assert result.status == "failed" and result.retryable and "lost again" in str(result.error)
    assert world.swept == []


@pytest.mark.parametrize("code", ["CF002", "CF003"])
async def test_cf002_and_cf003_are_non_retryable_and_end_the_job_through_fail(
    monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    fc_settings(monkeypatch)
    world = fc_world()
    world.sweep_fail = {1: code}
    result = await run(world, FcLoader([keys(0, 5)]), make_job())
    assert result.status == "failed" and not result.retryable and world.swept == []
    assert code in str(result.error)
    assert world.ended == [] and len(world.failed_jobs) == 1


async def test_always_allow_lets_a_small_pass_through_above_the_ratio(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fc_settings(
        monkeypatch, ingest_full_compare_max_delete_ratio=0.2, ingest_full_compare_always_allow=9
    )
    world = fc_world()
    result = await run(world, FcLoader([keys(0, 1)]), make_job())  # 9 of 10 missing, <= 9 allowed
    assert result.status == "succeeded" and len(world.swept) == 9


async def test_seen_keys_drop_empty_whitespace_and_over_long_keys() -> None:
    from cem.ingestion.runner import MAX_SOURCE_KEY_LENGTH, _seen_keys

    page = Page(
        [rec("ok"), SourceRecord("  ", {"v": 1}), SourceRecord("", {"v": 1}),
         SourceRecord("x" * (MAX_SOURCE_KEY_LENGTH + 1), {"v": 1}),
         SourceRecord("y" * MAX_SOURCE_KEY_LENGTH, {"v": 1})],
        None, None,
        [SourceReject("r", "bad"), SourceReject("\t", "bad"), SourceReject(None, "bad")],
    )  # fmt: skip
    assert _seen_keys(page) == ["ok", "y" * MAX_SOURCE_KEY_LENGTH, "r"]


async def test_the_candidate_count_runs_in_key_range_slices_one_per_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fc_settings(monkeypatch, ingest_full_compare_sweep_batch=4)
    world = fc_world(10)
    result = await run(world, FcLoader([keys(0, 8)]), make_job())
    assert result.status == "succeeded" and world.swept == ["k08", "k09"]
    assert world.candidate_slices == 3  # 4 + 4 + 2 keys
    assert world.phases == ["sweep"]


async def test_a_refusal_after_a_candidate_slice_is_not_left_in_phase_sweep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fc_settings(monkeypatch, ingest_full_compare_max_delete_ratio=0.2)
    world = fc_world()
    first = await run(world, FcLoader([keys(0, 1)]), make_job())
    assert first.status == "failed" and "sweep" not in world.phases
    # a lease reclaim re-runs the job: the same refusal, nothing marked
    world.batches.clear()
    again = await run(world, FcLoader([keys(0, 1)]), make_job())
    assert again.status == "failed" and not again.retryable
    assert world.swept == [] and world.sweep_slices == 0 and "sweep" not in world.phases


async def test_the_last_sweep_slice_finishes_without_reading_a_new_verdict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.unit.fakes import FakeStore

    fc_settings(monkeypatch, ingest_full_compare_sweep_batch=5)
    world = fc_world(10)
    original = FakeStore.fc_sweep_slice

    async def request_during_last_slice(self: Any, *a: Any, **kw: Any) -> Any:
        marked, last = await original(self, *a, **kw)
        if last is None:
            self.world.control_request = "pause"  # arrives while the last slice is in flight
        return marked, last

    monkeypatch.setattr(FakeStore, "fc_sweep_slice", request_during_last_slice)
    result = await run(world, FcLoader([keys(0, 5)]), make_job())
    # finished like a last page that races a request: succeeded, not paused
    assert result.status == "succeeded" and world.fc[1]["phase"] == "done"
    assert world.honoured == []


async def test_a_restart_resets_the_page_cap_counter(monkeypatch: pytest.MonkeyPatch) -> None:
    fc_settings(monkeypatch)
    world = fc_world()

    def lose_seen(n: int) -> None:
        if n == 4:  # the candidates transaction after the two pages
            world.seen[1].clear()

    world.on_control_read = lose_seen
    # 2 pages per pass: with a cap of 3 pages, a counter that survived the restart would trip it
    result = await run_job(
        FcLoader([keys(0, 5), keys(5, 10)]), make_job(), world.uow(), SESSION, max_pages=3
    )
    assert result.status == "succeeded" and world.fc[1]["restarts"] == 1


async def test_the_restart_deletes_seen_keys_in_batches_across_transactions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fc_settings(monkeypatch)
    world = fc_world()
    world.delete_batch = 3
    world.seen[1] = {"", *[f"k{i:02d}" for i in range(7)]}
    world.fc[1] = {"started_at": NOW, "phase": "paging", "seen_count": 7, "live_count": None,
                   "candidate_count": None, "deleted_count": 0, "sweep_after_key": None,
                   "restarts": 0}  # fmt: skip
    world.seen[1].discard("")  # the sentinel is gone: the seen keys are lost
    result = await run(world, FcLoader([keys(0, 10)]), make_job())
    assert result.status == "succeeded"
    assert world.delete_batches == 3  # 7 keys in batches of 3: 3 + 3 + 1 (a transaction each)


async def test_a_full_compare_pass_ignores_the_cursor_and_a_start_watermark() -> None:
    world = fc_world()
    world.cursor = "stored-cursor"
    loader = FcLoader([keys(0, 10)])
    await run(world, loader, make_job(start_watermark="override"))
    assert loader.seen[0].watermark is None


async def test_a_delta_checkpoint_is_reset_when_the_loader_becomes_full_compare() -> None:
    world = fc_world()
    world.checkpoints[1] = Checkpoint(page_token="1", watermark="w1", pages_done=1, rows_done=5)
    loader = FcLoader([keys(0, 5), keys(5, 10)])
    result = await run(world, loader, make_job())
    assert result.status == "succeeded"
    assert loader.seen[0].page_token is None and loader.seen[0].progress_watermark is None


async def test_the_reset_checkpoint_is_persisted_even_when_the_run_starts_paused() -> None:
    world = fc_world()
    world.checkpoints[1] = Checkpoint(page_token="1", watermark="w1", pages_done=1, rows_done=5)
    world.control_request = "pause"  # pending when the run starts: no batch, no page
    first = await run(world, FcLoader([keys(0, 5), keys(5, 10)]), make_job())
    assert first.status == "paused" and world.batches == {}
    assert world.checkpoints[1] == Checkpoint()  # the stale delta checkpoint is gone for good

    world.control_request = None  # resumed later: the state row exists now, the checkpoint is clean
    loader = FcLoader([keys(0, 5), keys(5, 10)])
    second = await run(world, loader, make_job())
    assert second.status == "succeeded"
    assert loader.seen[0].page_token is None and loader.seen[0].progress_watermark is None


async def test_the_restart_resumes_each_delete_batch_after_the_last_deleted_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fc_settings(monkeypatch)
    world = fc_world()
    world.delete_batch = 3
    world.seen[1] = {f"k{i:02d}" for i in range(7)}  # no sentinel: lost
    world.fc[1] = {"started_at": NOW, "phase": "paging", "seen_count": 7, "live_count": None,
                   "candidate_count": None, "deleted_count": 0, "sweep_after_key": None,
                   "restarts": 0}  # fmt: skip
    await run(world, FcLoader([keys(0, 10)]), make_job())
    assert world.delete_afters == [None, "k02", "k05"]  # keyset, never from the front again


async def test_the_sweep_logs_slices_at_debug_and_progress_every_hundred_slices(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from structlog.testing import capture_logs

    fc_settings(monkeypatch, ingest_full_compare_sweep_batch=2)
    world = fc_world(250)
    with capture_logs() as events:
        result = await run(world, FcLoader([keys(0, 5)]), make_job())
    assert result.status == "succeeded" and world.sweep_slices == 126
    slices = [e for e in events if e["event"] == "full_compare_slice"]
    assert len(slices) == 126 and {e["log_level"] for e in slices} == {"debug"}
    progress = [e for e in events if e["event"] == "full_compare_progress"]
    assert [(e["slices"], e["finished"]) for e in progress] == [(100, False), (126, True)]
    assert all(e["log_level"] == "info" for e in progress)
    assert progress[-1]["marked"] == 245


async def test_full_compare_is_refused_for_a_core_feed() -> None:
    world = World(feed=CORE)

    class CoreFc(FcLoader):
        entity = "alert"

    with pytest.raises(InvalidJobRequestError, match="lands_in"):
        await run(world, CoreFc([[rec("a")]]), make_job())
    assert world.batches == {}


@pytest.mark.parametrize("how", ["pause", "cancel"])
async def test_a_pause_or_cancel_that_is_applied_is_logged_as_honoured(how: str) -> None:
    world = World()
    world.control_request = how
    world.control_requested_by = "ui/jane"
    result = await run(world, PagedLoader([[rec("a")], [rec("b")]]), make_job())
    assert result.status == {"pause": "paused", "cancel": "cancelled"}[how]
    assert world.honoured == [(1, how, "ui/jane")]
    # logged in the transaction that ends the job, before end_job
    events = world.events
    h = next(i for i, e in enumerate(events) if ":honoured:" in e)
    assert h < next(i for i, e in enumerate(events) if e.endswith(f"end_job:{result.status}"))
    assert events[h].split(":")[0] == events[-1].split(":")[0]


async def test_a_run_that_finishes_logs_no_honoured_row() -> None:
    world = World()
    await run(world, PagedLoader([[rec("a")]]), make_job())
    assert world.honoured == [] and world.dropped == []


# ---- the final transaction acts on the fresh gate -----------------------------------------------


def stop_then_change_at_final_read(world: World, change: Any) -> list[Any]:
    """Pages [a], [b], [c]: a pause arrives while page two is fetched, so page two's gate (read 3)
    sees it; ``change`` runs just before the FINAL transaction's gate read (read 4)."""

    def on_read(n: int) -> None:
        if n == 4:
            change()

    world.on_control_read = on_read

    def request_pause(index: int, _ctx: Any) -> None:
        if index == 1:
            world.control_request = "pause"

    return [PagedLoader([[rec("a")], [rec("b")], [rec("c")]], on_fetch=request_pause)]


async def test_a_pause_withdrawn_before_the_final_transaction_releases_the_job() -> None:
    world = World()
    (loader,) = stop_then_change_at_final_read(
        world,
        lambda: setattr(world, "control_request", None),  # resumed in the window
    )
    result = await run(world, loader, make_job())

    assert result.status == "released"
    assert world.released == [(1, "w1")] and world.ended == []  # back to queued, no job end
    assert world.honoured == [] and world.dropped == []  # nothing was applied, nothing is logged
    assert world.batches[1]["status"] == "stopped" and world.batches[1]["watermark_to"] == "w2"
    assert [w.record.source_key for w in world.written] == ["a", "b"]  # the page in hand is in
    assert world.cursor is None and world.checkpoints[1] == Checkpoint("2", "w2", None, 2, 2)

    # the next claim resumes from the checkpoint in a new batch
    world.on_control_read = None
    resumed = await run(world, PagedLoader([[rec("a")], [rec("b")], [rec("c")]]), make_job())
    assert resumed.status == "succeeded" and world.cursor == "w3"


async def test_a_cancel_that_replaces_a_pause_before_the_final_transaction_cancels() -> None:
    world = World()

    def cancel_instead() -> None:
        world.control_request = "cancel"
        world.control_requested_by = "ui/bob"

    (loader,) = stop_then_change_at_final_read(world, cancel_instead)
    result = await run(world, loader, make_job())

    assert result.status == "cancelled" and world.ended == ["cancelled"]
    assert world.honoured == [(1, "cancel", "ui/bob")]  # the action and its requester come from NOW
    assert world.batches[1]["status"] == "stopped" and world.batches[1]["watermark_to"] is None
    assert world.released == [] and world.cursor is None


async def test_load_events_follow_the_logging_standard() -> None:
    from structlog.testing import capture_logs

    world = World()
    with capture_logs() as events:
        await run(world, PagedLoader([[rec("a")], [rec("b")]]), make_job())
    by = {e["event"]: e for e in events}
    assert [e["log_level"] for e in events if e["event"] == "page_committed"] == ["debug", "debug"]
    assert by["load_progress"]["pages"] == 2 and by["load_progress"]["log_level"] == "info"
    done = by["load_finished"]
    assert done["outcome"] == "success" and done["job_status"] == "succeeded"
    assert done["attempt"] == 2 and isinstance(done["duration_ms"], int)
    assert (done["rows_received"], done["rows_changed"], done["rows_rejected"]) == (2, 2, 0)
    assert done["watermark_moved"] is True and "watermark_to" not in done


async def test_no_load_event_carries_a_raw_watermark() -> None:
    """A watermark may be a source token (a cursor, a signed URL): events say only whether the
    watermark moved."""
    from dataclasses import replace

    from structlog.testing import capture_logs

    loader = PagedLoader([[rec("a")], [rec("b")]])
    original = loader.fetch_page

    async def wrapped(ctx: Any) -> Any:
        page = await original(ctx)
        return replace(page, watermark="WATERMARK-CANARY")

    loader.fetch_page = wrapped  # type: ignore[method-assign]
    with capture_logs() as events:
        await run(World(), loader, make_job())
    assert "WATERMARK-CANARY" not in repr(events)
    done = next(e for e in events if e["event"] == "load_finished")
    assert done["watermark_moved"] is True


async def test_a_failed_load_logs_a_stable_code_and_the_exception() -> None:
    from structlog.testing import capture_logs

    world = World()

    class Looping(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            return Page([rec("k")], next_page_token="same", watermark="w")

    with capture_logs() as events:
        await run(world, Looping([]), make_job())
    (failed,) = [e for e in events if e["event"] == "load_failed"]
    assert failed["error_code"] == "paging_loop" and failed["outcome"] == "failure"
    assert failed["log_level"] == "error" and failed["error_type"] == "RunAbortedError"
    assert isinstance(failed["exc_info"], BaseException) and failed["retryable"] is False


async def test_a_lost_lease_logs_load_lost_with_the_batch() -> None:
    from structlog.testing import capture_logs

    world = World()
    world.job_status = "queued"
    with capture_logs() as events:
        result = await run(world, PagedLoader([[rec("a")]]), make_job())
    assert result.status == "lost"
    (lost_event,) = [e for e in events if e["event"] == "load_lost"]
    assert lost_event["log_level"] == "warning" and "load_batch_id" in lost_event


async def test_progress_is_logged_every_hundred_pages() -> None:
    from structlog.testing import capture_logs

    world = World()
    pages = [[rec(f"k{i}")] for i in range(101)]
    with capture_logs() as events:
        await run(world, PagedLoader(pages), make_job())
    assert [e["pages"] for e in events if e["event"] == "load_progress"] == [100, 101]


async def test_shutdown_cancellation_is_logged_at_info_as_cancelled() -> None:
    from structlog.testing import capture_logs

    world = World()

    class Cancelled(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            raise asyncio.CancelledError

    with capture_logs() as events, pytest.raises(asyncio.CancelledError):
        await run(world, Cancelled([]), make_job())
    (ev,) = [e for e in events if e["event"] == "load_interrupted"]
    assert ev["log_level"] == "info" and ev["outcome"] == "cancelled"


# ---- out-of-range values reject one row, never the page (G10) ----------------------------------


async def test_an_overflowing_source_updated_at_rejects_that_row_only() -> None:
    sentinel = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone(timedelta(hours=-5)))
    bad = SourceRecord("bad", {"v": 1}, source_updated_at=sentinel)
    good = SourceRecord("good", {"v": 2})
    valid, rejected = await runner_mod.prepare_rows([bad, good])
    assert [w.record.source_key for w in valid] == ["good"]
    assert [r.source_key for r, _ in rejected] == ["bad"]
    assert isinstance(rejected[0][1], ValueError)


async def test_overflowing_payload_values_reject_that_row_only() -> None:
    from decimal import Decimal

    huge = SourceRecord("huge", {"d": Decimal("1E+1000000")})
    late = SourceRecord(
        "late", {"t": datetime(9999, 12, 31, 23, 59, tzinfo=timezone(timedelta(hours=-5)))}
    )
    good = SourceRecord("good", {"v": 2})
    valid, rejected = await runner_mod.prepare_rows([huge, late, good])
    assert [w.record.source_key for w in valid] == ["good"]
    assert [r.source_key for r, _ in rejected] == ["huge", "late"]
    for r, _ in rejected:  # best-effort payload for the reject row must not raise either
        runner_mod._reject_payload(r)


async def test_a_non_str_payload_key_is_rejected_with_a_json_payload() -> None:
    with pytest.raises(TypeError, match="dict key int"):
        prepare_row(SourceRecord("k", {"a": [{1: "x"}]}))  # type: ignore[dict-item]
    world = World()
    bad = [SourceRecord("intkey", {"a": {1: "x"}}), SourceRecord("boolkey", {True: 1})]
    result = await run(world, PagedLoader([[rec("ok"), *bad]]))  # type: ignore[list-item]
    assert (result.rows_changed, result.rows_rejected) == (1, 2)
    assert all("unsupported type" in r.reason for r in world.rejects)
    import json

    payloads = {r.source_key: json.loads(r.payload_json or "null") for r in world.rejects}
    assert payloads == {"intkey": {"a": {"1": "x"}}, "boolkey": {"true": 1}}


# ---- an overlong key is clipped before it is stored in a rejected row ---------------------------


async def test_an_overlong_rejected_key_is_clipped_to_the_limit_with_an_ellipsis() -> None:
    limit = runner_mod.MAX_SOURCE_KEY_LENGTH
    long_key = "k" * (limit + 50)
    world = World()
    result = await run(world, PagedLoader([[rec("ok"), rec(long_key)]]))
    assert (result.rows_changed, result.rows_rejected) == (1, 1)
    (stored,) = [r.source_key for r in world.rejects]
    assert stored is not None and len(stored) == limit
    assert stored == runner_mod._clip_key(long_key)
    assert stored.startswith("k" * (limit - 34) + "…#")  # the cut prefix, an ellipsis, the digest


async def test_an_overlong_key_in_a_loader_reject_is_clipped_too() -> None:
    limit = runner_mod.MAX_SOURCE_KEY_LENGTH
    world = World()

    class Rejecting(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            return Page(
                [rec("a")],
                rejects=[SourceReject("x" * (limit + 1), "bad"), SourceReject(None, "no key")],
            )

    result = await run(world, Rejecting([]))
    assert (result.rows_changed, result.rows_rejected) == (1, 2)
    assert [(r.source_key, r.reason) for r in world.rejects] == [
        (runner_mod._clip_key("x" * (limit + 1)), "bad"),
        (None, "no key"),
    ]


async def test_a_key_of_exactly_the_limit_is_stored_unchanged() -> None:
    limit = runner_mod.MAX_SOURCE_KEY_LENGTH
    exact = "e" * limit
    world = World()

    class Rejecting(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            return Page(
                [SourceRecord(exact, {"a": {1: "bad key type"}})],  # type: ignore[dict-item]
                rejects=[SourceReject(exact, "bad")],
            )

    await run(world, Rejecting([]))
    assert sorted(r.source_key or "" for r in world.rejects) == [exact, exact]


def test_overlong_keys_that_share_a_prefix_clip_to_different_keys() -> None:
    """The open-reject rule merges rows of the same key and reason: a clip that made two overlong
    keys equal would hide one of the rejects. The clip carries a digest of the whole key."""
    limit = runner_mod.MAX_SOURCE_KEY_LENGTH
    a = runner_mod._clip_key("p" * limit + "a")
    b = runner_mod._clip_key("p" * limit + "b")
    assert a != b
    assert a is not None and b is not None and len(a) == len(b) == limit
    assert runner_mod._clip_key("p" * limit + "a") == a  # stable: the same key clips the same way
    for longest in ("p" * (limit * 8), "😀" * (limit + 1)):
        clipped = runner_mod._clip_key(longest)
        assert clipped is not None and len(clipped) == limit


def test_a_key_up_to_the_limit_and_a_non_key_are_not_clipped() -> None:
    limit = runner_mod.MAX_SOURCE_KEY_LENGTH
    assert runner_mod._clip_key("k" * limit) == "k" * limit
    assert runner_mod._clip_key(None) is None
    assert runner_mod._clip_key("") == ""


def test_an_overlong_key_that_cannot_be_utf8_encoded_is_clipped_without_raising() -> None:
    limit = runner_mod.MAX_SOURCE_KEY_LENGTH
    clipped = runner_mod._clip_key("a" * limit + "\ud800")
    assert clipped is not None and len(clipped) == limit
    other = runner_mod._clip_key("a" * limit + "\ud801")
    assert other != clipped  # distinct lone surrogates are distinct keys
    # a surrogate in the kept prefix stays in it; the store turns such a key into NULL
    assert runner_mod._clip_key("\ud800" + "a" * limit) is not None


def test_seen_keys_still_use_the_unclipped_key() -> None:
    limit = runner_mod.MAX_SOURCE_KEY_LENGTH
    page = Page([rec("k" * limit), rec("k" * (limit + 1))])
    assert runner_mod._seen_keys(page) == ["k" * limit]  # too long for the seen table: skipped


# ---- a page's rejects are recorded in ONE call, in the page's transaction -------------------------


async def test_a_pages_chunk_rejects_and_page_rejects_are_recorded_in_one_call() -> None:
    world = World()
    bad = SourceRecord("n", {"v": 1}, source_updated_at=datetime(2026, 1, 1))  # naive: rejected

    class Rejecting(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            return Page(
                [
                    rec("a"),
                    bad,
                    rec("b"),
                    SourceRecord("m", {"v": 1}, source_updated_at=datetime(2026, 1, 1)),
                ],
                rejects=[SourceReject("p", "bad item")],
            )

    result = await run(world, Rejecting([]), batch_size=2)  # two chunks, each with a reject
    assert (result.rows_changed, result.rows_rejected) == (2, 3)
    assert world.reject_calls == [False]  # one call for both chunks and the page rejects
    assert [r.source_key for r in world.rejects] == ["n", "m", "p"]


async def test_a_backfill_page_records_its_rejects_as_a_backfill() -> None:
    world = World()

    class Rejecting(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            return Page([rec("a")], rejects=[SourceReject("p", "bad item")])

    await run(world, Rejecting([]), _backfill_job(1))
    assert world.reject_calls and all(world.reject_calls)


# ---- M1: permanent failures are not retried; M3: a longer token loop is caught --------------------


def _http_error(status: int) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", "https://api.example.com/items")
    return httpx.HTTPStatusError(
        "x", request=request, response=httpx.Response(status, request=request)
    )


@pytest.mark.parametrize(
    ("status", "retryable"),
    [(301, False), (302, False), (400, False), (401, False), (403, False), (404, False),
     (408, True), (425, True), (429, True), (500, True), (503, True)],
)  # fmt: skip
async def test_http_status_decides_whether_the_failure_is_retried(
    status: int, retryable: bool
) -> None:
    class Failing(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            raise _http_error(status)

    result = await run(World(), Failing([]), make_job())
    assert result.status == "failed" and result.retryable is retryable


async def test_a_transport_error_stays_retryable() -> None:
    class Failing(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            raise httpx.ConnectError("down", request=httpx.Request("GET", "https://x.test/"))

    assert (await run(World(), Failing([]), make_job())).retryable is True


async def test_a_loader_config_error_is_not_retried() -> None:
    from cem.ingestion.errors import LoaderConfigError

    class Failing(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            raise LoaderConfigError("CEM_X_URL is not set")

    result = await run(World(), Failing([]), make_job())
    assert result.status == "failed" and result.retryable is False
    assert "CEM_X_URL is not set" in str(result.error)


async def test_a_token_cycle_longer_than_one_step_is_a_paging_loop() -> None:
    class Cycle(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            self.seen.append(ctx)
            nxt = {None: "A", "A": "B", "B": "A"}[ctx.page_token]
            return Page([], next_page_token=nxt)

    loader = Cycle([])
    result = await run_job(loader, make_job(), World().uow(), SESSION, max_pages=1000)
    assert result.status == "failed" and not result.retryable
    assert "paging loop" in str(result.error)
    assert len(loader.seen) == 3  # None, A, B: B answered A again, which was already called with


# ---- I8: Retry-After from a 429 / 503 -------------------------------------------------------------


def _limited(status: int, retry_after: str | None) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", "https://api.example.com/items")
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    return httpx.HTTPStatusError(
        "x", request=request, response=httpx.Response(status, headers=headers, request=request)
    )


@pytest.mark.parametrize(
    ("status", "header", "expected"),
    [(429, "3600", 3600.0), (503, "120", 120.0), (429, " 7 ", 7.0), (429, "0", None),
     (429, "-5", None), (429, "nan", None), (429, "inf", None), (429, "soon", None),
     (429, "", None), (429, None, None), (500, "60", None), (401, "60", None),
     (429, "99999999", runner_mod.MAX_RETRY_AFTER_S)],
)  # fmt: skip
def test_retry_after_is_validated_and_capped(
    status: int, header: str | None, expected: float | None
) -> None:
    assert runner_mod.retry_after_s(_limited(status, header)) == expected


def test_retry_after_reads_an_http_date() -> None:
    soon = datetime.now(UTC) + timedelta(seconds=600)
    got = runner_mod.retry_after_s(_limited(429, soon.strftime("%a, %d %b %Y %H:%M:%S GMT")))
    assert got is not None and 590 <= got <= 600
    past = datetime.now(UTC) - timedelta(hours=1)
    assert (
        runner_mod.retry_after_s(_limited(429, past.strftime("%a, %d %b %Y %H:%M:%S GMT"))) is None
    )
    assert runner_mod.retry_after_s(_limited(429, "Mon, 99 Foo 2026 99:99:99 GMT")) is None


def test_retry_after_ignores_other_errors() -> None:
    assert runner_mod.retry_after_s(RuntimeError("x")) is None


async def test_a_429_run_result_carries_retry_after() -> None:
    class Limited(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            raise _limited(429, "1800")

    result = await run(World(), Limited([]), make_job())
    assert result.status == "failed" and result.retryable and result.retry_after_s == 1800.0


async def test_a_long_token_cycle_is_caught_and_only_digests_are_kept() -> None:
    big = "x" * 2048

    class Cycle(PagedLoader):
        async def fetch_page(self, ctx: Any) -> Any:
            n = int((ctx.page_token or f"{big}0")[len(big) :])
            return Page([], next_page_token=f"{big}{(n + 1) % 50}")

    result = await run_job(Cycle([]), make_job(), World().uow(), SESSION, max_pages=1000)
    assert result.status == "failed" and "paging loop" in str(result.error)
    assert len(runner_mod._token_digest(big)) == 16
