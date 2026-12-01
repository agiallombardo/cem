"""full_compare end to end through the runner against PostgreSQL 17: deletion detection, the safety
ratio, resume, lost seen keys, pause/cancel/lost during the sweep, the seen-key purge, volume."""

from __future__ import annotations

import time
import tracemalloc
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.config import Settings, get_settings
from cem.db.transaction import transaction
from cem.ingestion import runner as runner_mod
from cem.ingestion import store as store_mod
from cem.ingestion.base import FetchContext, Page, SourceRecord
from cem.ingestion.errors import InvalidJobRequestError
from cem.ingestion.jobs import JobStore
from cem.ingestion.runner import RunResult, run_job
from cem.ingestion.scheduler import purge_full_compare_seen
from cem.ingestion.service import control_job
from cem.ingestion.store import JobRow, sql_unit_of_work
from cem.repositories import ingest as ingest_repo
from tests.integration.conftest import (
    Feed,
    ScriptedLoader,
    make_session,
    register_feed,
    scripted_loader,
)
from tests.integration.test_ingest_e2e_db import (
    _claim_job,
    _enqueue_and_claim,
    _job,
    _rows,
)

pytestmark = pytest.mark.integration

FC = {"load_kind": "full_compare"}
Hook = Callable[[], Awaitable[None]]


@pytest.fixture(autouse=True)
def _no_clock_margin(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests seed a feed with a real pass and sweep seconds later, so every seeded key is inside
    the production clock-skew margin (store.FC_CLOCK_SKEW_MARGIN). Run with no margin, except the test
    of the margin itself."""
    if "keeps_clock_margin" not in request.keywords:
        monkeypatch.setattr(store_mod, "FC_CLOCK_SKEW_MARGIN", timedelta(0))


def _key(i: int) -> str:
    return f"k{i:06d}"


def _rec(i: int, v: int = 1) -> SourceRecord:
    return SourceRecord(_key(i), {"v": v, "i": i})


def _paged(keys: list[int], per_page: int, v: int = 1) -> Callable[[FetchContext], Page]:
    """A full listing of ``keys`` in pages of ``per_page``; the token is the page index."""

    def script(ctx: FetchContext) -> Page:
        n = int(ctx.page_token) if ctx.page_token else 0
        chunk = keys[n * per_page : (n + 1) * per_page]
        last = (n + 1) * per_page >= len(keys)
        return Page([_rec(i, v) for i in chunk], None if last else str(n + 1), f"w{n + 1}")

    return script


def _settings(monkeypatch: pytest.MonkeyPatch, **update: Any) -> None:
    patched: Settings = get_settings().model_copy(update=update)
    monkeypatch.setattr(runner_mod, "get_settings", lambda: patched)
    monkeypatch.setattr(store_mod, "get_settings", lambda: patched)


async def _run(
    engine: AsyncEngine, loader: ScriptedLoader, job: JobRow, after_tx: Hook | None = None
) -> RunResult:
    inner = sql_unit_of_work(engine)

    @asynccontextmanager
    async def uow(actor: str) -> Any:
        async with inner(actor) as store:
            yield store
        if after_tx is not None:
            await after_tx()  # after the commit

    return await run_job(loader, job, uow, make_session(), batch_size=50)


async def _pass(
    engine: AsyncEngine,
    feed: Feed,
    keys: list[int],
    *,
    per_page: int = 25,
    v: int = 1,
) -> tuple[JobRow, RunResult, ScriptedLoader]:
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(feed, _paged(keys, per_page, v), **FC)
    return job, await _run(engine, loader, job), loader


async def _state(engine: AsyncEngine, job_id: int) -> dict[str, Any]:
    async with transaction(engine, "test") as conn:
        row = (
            (
                await conn.execute(
                    text("SELECT * FROM landing.full_compare_state WHERE job_id = :j"),
                    {"j": job_id},
                )
            )
            .mappings()
            .one()
        )
    return dict(row)


async def _current(engine: AsyncEngine, feed: Feed) -> dict[str, bool]:
    rows = await _rows(
        engine,
        "SELECT source_key, is_deleted FROM landing.source_record_current "
        "WHERE source_system_id = :s AND entity = :e",
        s=feed.source_system_id,
        e=feed.entity,
    )
    return {r[0]: r[1] for r in rows}


async def _deleted_versions(engine: AsyncEngine, feed: Feed) -> list[tuple[Any, ...]]:
    return await _rows(
        engine,
        "SELECT source_key, payload::text, payload_hash = landing.empty_payload_hash() "
        "FROM landing.source_record WHERE source_system_id = :s AND entity = :e AND is_deleted "
        "ORDER BY source_key",
        s=feed.source_system_id,
        e=feed.entity,
    )


async def _requeue_and_claim(engine: AsyncEngine, job: JobRow, error: str | None) -> JobRow:
    async with transaction(engine, "worker:t") as conn:
        await JobStore(conn).requeue(job.job_id, "t", 0, error)
    return await _claim_job(engine, job.job_id)


async def _seen_count(engine: AsyncEngine, job_id: int) -> int:
    rows = await _rows(
        engine,
        "SELECT count(*) FROM landing.full_compare_seen WHERE job_id = :j AND source_key <> ''",
        j=job_id,  # the pass's sentinel row (the empty key) is not a recorded key
    )
    return int(rows[0][0])


async def _seeded(engine: AsyncEngine, n: int = 100) -> Feed:
    feed = await register_feed(engine)
    _, result, _ = await _pass(engine, feed, list(range(n)))
    assert (result.status, result.rows_changed) == ("succeeded", n)
    return feed


# ---- a, b: deletion and coming back ----------------------------------------------------------------


async def test_keys_missing_from_a_later_full_pass_are_marked_deleted(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine)
    gone = [5, 15, 25, 35, 45, 55, 65, 75, 85, 95]
    flagged = SourceRecord(_key(50), {"v": 1, "i": 50}, is_deleted=True)  # source says deleted
    keys = [i for i in range(100) if i not in gone]

    def script(ctx: FetchContext) -> Page:
        page = _paged(keys, 30)(ctx)
        page.records = [flagged if r.source_key == _key(50) else r for r in page.records]
        return page

    job = await _enqueue_and_claim(engine, feed, "scheduled")
    result = await _run(engine, scripted_loader(feed, script, **FC), job)

    # 10 swept + 1 the source itself flagged deleted
    assert (result.status, result.rows_received, result.rows_changed) == ("succeeded", 90, 11)
    cur = await _current(engine, feed)
    assert sorted(k for k, d in cur.items() if d) == sorted([_key(i) for i in gone] + [_key(50)])
    versions = await _deleted_versions(engine, feed)
    swept = [v for v in versions if v[0] != _key(50)]
    assert [v[0] for v in swept] == [_key(i) for i in gone]
    assert all(v[1] == "{}" and v[2] for v in swept)  # empty payload, the empty-payload hash
    st = await _state(engine, job.job_id)
    assert (st["phase"], st["live_count"], st["candidate_count"], st["deleted_count"]) == (
        "done",
        99,
        10,
        10,
    )  # fmt: skip  (live 99: key 50 was already deleted by the page itself)
    assert st["seen_count"] == 90 == await _seen_count(engine, job.job_id)
    batch = await _rows(
        engine,
        "SELECT load_kind, status, rows_changed FROM landing.load_batch WHERE load_batch_id = :b",
        b=result.load_batch_id,
    )
    assert batch == [("full_compare", "succeeded", 11)]
    assert (await _job(engine, job.job_id))["status"] == "succeeded"
    async with transaction(engine, "test") as conn:  # the job read model carries the state
        out = await ingest_repo.get_job(conn, job.job_id)
    assert out is not None and out.full_compare is not None
    assert out.full_compare.model_dump() == {
        "phase": "done", "seen_count": 90, "live_count": 99, "candidate_count": 10,
        "deleted_count": 10, "restarts": 0,
    }  # fmt: skip


async def test_a_key_that_comes_back_gets_a_new_live_version(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine)
    gone = [7, 8]
    _, r2, _ = await _pass(engine, feed, [i for i in range(100) if i not in gone])
    assert r2.rows_changed == 2
    assert (await _current(engine, feed))[_key(7)] is True

    _, r3, _ = await _pass(engine, feed, list(range(100)))  # 7 and 8 are back, unchanged payload
    assert (r3.status, r3.rows_changed) == ("succeeded", 2)
    assert (await _current(engine, feed))[_key(7)] is False
    versions = await _rows(
        engine,
        "SELECT is_deleted FROM landing.source_record WHERE source_system_id = :s AND source_key = :k "
        "ORDER BY source_record_id",
        s=feed.source_system_id,
        k=_key(7),
    )
    assert versions == [(False,), (True,), (False,)]


# ---- c, d: crash mid-paging, lost seen keys ---------------------------------------------------------


async def test_crash_mid_paging_resumes_from_the_checkpoint_with_the_right_result(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine)
    gone = [3, 90]
    keys = [i for i in range(100) if i not in gone]
    crash = {"on": True}
    inner = _paged(keys, 20)

    def script(ctx: FetchContext) -> Page:
        if crash["on"] and ctx.page_token == "2":
            raise RuntimeError("source connection reset")
        return inner(ctx)

    job = await _enqueue_and_claim(engine, feed, "scheduled")
    first = await _run(engine, scripted_loader(feed, script, **FC), job)
    assert first.status == "failed"
    assert (await _current(engine, feed))[_key(3)] is False  # nothing swept yet
    assert (await _state(engine, job.job_id))["phase"] == "paging"

    crash["on"] = False
    again = await _requeue_and_claim(engine, job, first.error)
    loader = scripted_loader(feed, script, **FC)
    second = await _run(engine, loader, again)
    assert second.status == "succeeded"
    assert loader.calls[0].page_token == "2"  # continued from the checkpoint
    st = await _state(engine, job.job_id)
    assert (st["phase"], st["restarts"], st["deleted_count"], st["seen_count"]) == (
        "done",
        0,
        2,
        98,
    )
    cur = await _current(engine, feed)
    assert sorted(k for k, d in cur.items() if d) == [_key(3), _key(90)]


async def test_lost_seen_keys_restart_the_run_from_page_one_and_mark_nothing_wrongly(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine)
    gone = [11]
    keys = [i for i in range(100) if i not in gone]
    crash = {"on": True}
    inner = _paged(keys, 20)

    def script(ctx: FetchContext) -> Page:
        if crash["on"] and ctx.page_token == "3":
            raise RuntimeError("source connection reset")
        return inner(ctx)

    job = await _enqueue_and_claim(engine, feed, "scheduled")
    first = await _run(engine, scripted_loader(feed, script, **FC), job)
    assert first.status == "failed" and await _seen_count(engine, job.job_id) == 60

    async with transaction(engine, "test") as conn:  # what a crash does to an UNLOGGED table
        await conn.execute(
            text("DELETE FROM landing.full_compare_seen WHERE job_id = :j"), {"j": job.job_id}
        )

    crash["on"] = False
    again = await _requeue_and_claim(engine, job, first.error)
    loader = scripted_loader(feed, script, **FC)
    second = await _run(engine, loader, again)
    assert second.status == "succeeded"
    assert loader.calls[0].page_token is None  # page one again
    st = await _state(engine, job.job_id)
    assert (st["restarts"], st["deleted_count"], st["seen_count"]) == (1, 1, 99)
    assert await _seen_count(engine, job.job_id) == 99
    cur = await _current(engine, feed)
    assert [k for k, d in cur.items() if d] == [_key(11)]  # only the really missing key
    cp = await _rows(
        engine, "SELECT pages_done FROM landing.ingest_checkpoint WHERE job_id = :j", j=job.job_id
    )
    assert cp == [(5,)]


# ---- e: the safety ratio ------------------------------------------------------------------------------


async def test_a_pass_that_would_delete_too_much_fails_non_retryably_and_marks_nothing(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine)
    job, result, _ = await _pass(engine, feed, list(range(20)))  # 80 of 100 missing
    assert result.status == "failed" and not result.retryable
    assert result.error == (
        "RunAbortedError: full_compare would mark 80 of 100 live records deleted (80.0%), "
        "above the limit of 20%; nothing was marked"
    )
    assert not any((await _current(engine, feed)).values())
    assert await _deleted_versions(engine, feed) == []
    row = await _job(engine, job.job_id)
    assert row["status"] == "failed" and row["lease_owner"] is None  # ended now, not reclaimed
    st = await _state(engine, job.job_id)
    assert (st["live_count"], st["candidate_count"], st["deleted_count"]) == (100, 80, 0)


async def test_an_empty_source_with_a_non_empty_feed_fails_and_marks_nothing(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine, 50)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    result = await _run(engine, scripted_loader(feed, lambda ctx: Page([]), **FC), job)
    assert result.status == "failed" and not result.retryable
    assert "no records from the source but 50 live records exist" in (result.error or "")
    assert not any((await _current(engine, feed)).values())
    assert (await _job(engine, job.job_id))["status"] == "failed"


async def test_exactly_the_limit_is_allowed(engine: AsyncEngine, quiet_queue: None) -> None:
    feed = await _seeded(engine)
    _, result, _ = await _pass(engine, feed, list(range(80)))  # 20 of 100 = 20%
    assert (result.status, result.rows_changed) == ("succeeded", 20)


# ---- f: concurrent writers -----------------------------------------------------------------------------


async def test_a_key_written_during_the_run_is_not_marked(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine)
    keys = [i for i in range(100) if i not in (10, 11)]
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(feed, _paged(keys, 30), **FC)
    fired: list[bool] = []

    async def concurrent_writer() -> None:
        if fired:
            return
        fired.append(True)
        async with transaction(engine, "other-lane") as conn:
            await conn.execute(  # another lane changes key 10 while we page
                text(
                    "UPDATE landing.source_record_current SET payload_hash = sha256('x'::bytea), "
                    "last_received_at = now() WHERE source_system_id = :s AND entity = :e "
                    "AND source_key = :k"
                ),
                {"s": feed.source_system_id, "e": feed.entity, "k": _key(10)},
            )
            await conn.execute(  # and a backfill creates a brand-new key
                text(
                    "INSERT INTO landing.source_record_current (source_system_id, entity, "
                    "source_key, payload_hash, is_deleted, last_received_at) "
                    "VALUES (:s, :e, 'newcomer', sha256('y'::bytea), false, now())"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )

    result = await _run(engine, loader, job, after_tx=concurrent_writer)
    assert (result.status, result.rows_changed) == ("succeeded", 1)  # only key 11
    cur = await _current(engine, feed)
    assert cur[_key(10)] is False and cur["newcomer"] is False and cur[_key(11)] is True
    st = await _state(engine, job.job_id)
    assert (st["live_count"], st["candidate_count"]) == (99, 1)  # newcomer is not a candidate


@pytest.mark.keeps_clock_margin
async def test_the_clock_margin_spares_keys_received_just_before_the_run(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """With the production margin, keys received within it of the run's start are not swept (a
    writer's clock may lag the database's); the next run sweeps them."""
    assert timedelta(minutes=5) == store_mod.FC_CLOCK_SKEW_MARGIN
    feed = await _seeded(engine)  # received seconds ago: inside the margin
    keys = [i for i in range(100) if i not in (3, 4)]
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    result = await _run(engine, scripted_loader(feed, _paged(keys, 30), **FC), job)
    assert (result.status, result.rows_changed) == ("succeeded", 0)
    cur = await _current(engine, feed)
    assert cur[_key(3)] is False and cur[_key(4)] is False  # spared, still live
    st = await _state(engine, job.job_id)
    assert (st["live_count"], st["candidate_count"]) == (0, 0)


# ---- g: pause, cancel, lost lease during the sweep ------------------------------------------------------


class _SweepProbe:
    """Counts sweep slices; fires ``action`` once, after the commit of slice ``at``."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, at: int, action: Hook) -> None:
        self.slices = 0
        self.at, self.action, self.fired = at, action, False
        original = store_mod.LandingStore.fc_sweep_slice

        async def counted(store: Any, *a: Any, **kw: Any) -> Any:
            self.slices += 1
            return await original(store, *a, **kw)

        monkeypatch.setattr(store_mod.LandingStore, "fc_sweep_slice", counted)

    async def after_tx(self) -> None:
        if self.slices >= self.at and not self.fired:
            self.fired = True
            await self.action()


async def _sweep_setup(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> tuple[Feed, JobRow, ScriptedLoader, list[int]]:
    _settings(
        monkeypatch, ingest_full_compare_sweep_batch=10, ingest_full_compare_max_delete_ratio=0.5
    )
    feed = await _seeded(engine)
    gone = list(range(2, 100, 3))  # 33 keys, spread over every slice
    keys = [i for i in range(100) if i not in gone]
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    return feed, job, scripted_loader(feed, _paged(keys, 50), **FC), gone


async def test_pause_during_the_sweep_stops_the_batch_and_resume_finishes_exactly(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    feed, job, loader, gone = await _sweep_setup(engine, monkeypatch)

    async def pause() -> None:
        await control_job(engine, "op", job.job_id, "pause")

    probe = _SweepProbe(monkeypatch, 2, pause)
    first = await _run(engine, loader, job, probe.after_tx)
    assert first.status == "paused" and probe.slices == 2
    st = await _state(engine, job.job_id)
    assert st["phase"] == "sweep" and 0 < st["deleted_count"] < len(gone)
    assert st["sweep_after_key"] == _key(19)
    assert first.rows_changed == st["deleted_count"]
    segs = await _rows(
        engine,
        "SELECT b.status, b.rows_changed FROM landing.ingest_job_batch jb "
        "JOIN landing.load_batch b USING (load_batch_id) WHERE jb.job_id = :j ORDER BY jb.segment",
        j=job.job_id,
    )
    assert segs[-1][0] == "stopped"

    await control_job(engine, "op", job.job_id, "resume")
    again = await _claim_job(engine, job.job_id)
    loader2 = scripted_loader(feed, _paged([], 1), **FC)
    second = await _run(engine, loader2, again)
    assert second.status == "succeeded" and loader2.calls == []  # no page fetched again
    st = await _state(engine, job.job_id)
    assert (st["phase"], st["deleted_count"], st["restarts"]) == ("done", len(gone), 0)
    assert first.rows_changed + second.rows_changed == len(gone)
    versions = await _deleted_versions(engine, feed)
    assert [v[0] for v in versions] == [_key(i) for i in gone]  # each exactly once
    assert (await _job(engine, job.job_id))["status"] == "succeeded"


async def test_cancel_during_the_sweep_stops_further_marks(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    feed, job, loader, gone = await _sweep_setup(engine, monkeypatch)

    async def cancel() -> None:
        await control_job(engine, "op", job.job_id, "cancel")

    probe = _SweepProbe(monkeypatch, 2, cancel)
    result = await _run(engine, loader, job, probe.after_tx)
    assert result.status == "cancelled" and probe.slices == 2  # no third slice
    marked = await _deleted_versions(engine, feed)
    st = await _state(engine, job.job_id)
    assert len(marked) == st["deleted_count"] == result.rows_changed and 0 < len(marked) < len(gone)
    assert (await _job(engine, job.job_id))["status"] == "cancelled"  # marks already made stay
    batch = await _rows(
        engine,
        "SELECT status FROM landing.load_batch WHERE load_batch_id = :b",
        b=result.load_batch_id,
    )
    assert batch == [("stopped",)]


async def test_a_lost_lease_during_the_sweep_writes_nothing_more(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    feed, job, loader, gone = await _sweep_setup(engine, monkeypatch)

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

    probe = _SweepProbe(monkeypatch, 2, lose_lease)
    result = await _run(engine, loader, job, probe.after_tx)
    assert result.status == "lost" and probe.slices == 2
    marked = await _deleted_versions(engine, feed)
    st = await _state(engine, job.job_id)
    assert len(marked) == st["deleted_count"] and 0 < len(marked) < len(gone)
    assert (await _job(engine, job.job_id))["status"] == "queued"


# ---- h: job=None, backfill ------------------------------------------------------------------------------


async def test_a_direct_run_of_a_full_compare_loader_is_refused(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    loader = scripted_loader(feed, _paged([1], 5), **FC)
    with pytest.raises(InvalidJobRequestError, match="cem ingest start"):
        await run_job(loader, None, sql_unit_of_work(engine), make_session())
    assert loader.calls == []
    rows = await _rows(
        engine,
        "SELECT count(*) FROM landing.load_batch WHERE source_system_id = :s",
        s=feed.source_system_id,
    )
    assert rows == [(0,)]


async def test_a_backfill_job_of_a_full_compare_loader_does_no_sweep(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine, 50)
    w_from = datetime(2025, 3, 1, tzinfo=UTC)
    job = await _enqueue_and_claim(
        engine, feed, "backfill", window_from=w_from, window_to=datetime(2025, 3, 2, tzinfo=UTC)
    )
    loader = scripted_loader(feed, lambda ctx: Page([_rec(0, 2)]), **FC)
    result = await _run(engine, loader, job)
    assert result.status == "succeeded"
    assert not any((await _current(engine, feed)).values())  # the other 49 keys stay live
    assert await _rows(
        engine, "SELECT count(*) FROM landing.full_compare_state WHERE job_id = :j", j=job.job_id
    ) == [(0,)]
    assert await _seen_count(engine, job.job_id) == 0
    kinds = await _rows(
        engine,
        "SELECT load_kind FROM landing.load_batch WHERE load_batch_id = :b",
        b=result.load_batch_id,
    )
    assert kinds == [("backfill",)]


# ---- i: purge of seen keys -------------------------------------------------------------------------------


async def test_purge_removes_seen_keys_of_finished_runs_only(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # a finished (done) run
    feed_a = await _seeded(engine, 30)
    done_job = (await _rows(engine, "SELECT max(job_id) FROM landing.ingest_job"))[0][0]
    # a failed run (ratio refusal): state is 'sweep' but the job is terminal
    feed_b = await _seeded(engine, 30)
    failed_job, failed, _ = await _pass(engine, feed_b, [0])
    assert failed.status == "failed"
    # a paused run, mid-sweep
    feed_c, paused_job_row, loader, _ = await _sweep_setup(engine, monkeypatch)

    async def pause() -> None:
        await control_job(engine, "op", paused_job_row.job_id, "pause")

    probe = _SweepProbe(monkeypatch, 1, pause)
    assert (await _run(engine, loader, paused_job_row, probe.after_tx)).status == "paused"

    before_done = await _seen_count(engine, done_job)
    before_failed = await _seen_count(engine, failed_job.job_id)
    before_paused = await _seen_count(engine, paused_job_row.job_id)
    assert before_done == 30 and before_failed == 1 and before_paused > 0

    purged = await purge_full_compare_seen(
        engine, 10
    )  # batch 10: the done job drains in exact batches
    assert purged >= before_done + before_failed
    assert await _seen_count(engine, done_job) == 0
    assert await _seen_count(engine, failed_job.job_id) == 0
    assert await _seen_count(engine, paused_job_row.job_id) == before_paused  # may resume

    # once the paused job finishes, its keys are purgeable too
    await control_job(engine, "op", paused_job_row.job_id, "resume")
    again = await _claim_job(engine, paused_job_row.job_id)
    assert (
        await _run(engine, scripted_loader(feed_c, _paged([], 1), **FC), again)
    ).status == "succeeded"
    await purge_full_compare_seen(engine, 10)
    assert await _seen_count(engine, paused_job_row.job_id) == 0
    assert feed_a and feed_b


# ---- j: volume --------------------------------------------------------------------------------------------


async def _bulk_seed(engine: AsyncEngine, feed: Feed, n: int) -> None:
    """n current keys whose hash matches the volume loader's payload (so a pass finds them
    unchanged), written straight into source_record_current."""
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "INSERT INTO landing.source_record_current (source_system_id, entity, source_key, "
                "payload_hash, is_deleted, last_received_at) "
                "SELECT :s, :e, 'k' || lpad(i::text, 7, '0'), "
                "sha256(convert_to('{\"i\"\\:' || i || ',\"v\"\\:1}', 'UTF8')), false, "
                "now() - interval '1 day' FROM generate_series(0, :n - 1) AS i"
            ),
            {"s": feed.source_system_id, "e": feed.entity, "n": n},
        )


def _volume_script(n: int, per_page: int) -> Callable[[FetchContext], Page]:
    omit = {i for i in range(n) if i % 100 == 7}  # 1%

    def script(ctx: FetchContext) -> Page:
        start = int(ctx.page_token) if ctx.page_token else 0
        stop = min(start + per_page, n)
        records = [
            SourceRecord(f"k{i:07d}", {"i": i, "v": 1}) for i in range(start, stop) if i not in omit
        ]
        return Page(records, None if stop >= n else str(stop), None)

    return script


async def _volume_pass(engine: AsyncEngine, n: int, *, trace: bool) -> tuple[float, int, RunResult]:
    feed = await register_feed(engine)
    await _bulk_seed(engine, feed, n)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(feed, _volume_script(n, 5000), **FC)
    if trace:
        tracemalloc.start()
    t0 = time.perf_counter()
    result = await _run(engine, loader, job)
    elapsed = time.perf_counter() - t0
    peak = 0
    if trace:
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
    assert (result.status, result.rows_changed) == ("succeeded", n // 100)
    st = await _state(engine, job.job_id)
    assert (st["live_count"], st["deleted_count"]) == (n, n // 100)
    return elapsed, peak, result


async def test_volume_300k_keys_one_percent_missing_memory_stays_flat(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    elapsed, _, _ = await _volume_pass(engine, 300_000, trace=False)
    _, small_peak, _ = await _volume_pass(engine, 30_000, trace=True)
    _, big_peak, _ = await _volume_pass(engine, 300_000, trace=True)
    print(
        f"\nVOLUME 300000 keys, 3000 omitted: wall {elapsed:.1f}s (no tracing); "
        f"python peak {big_peak / 1e6:.1f} MB at 300k vs {small_peak / 1e6:.1f} MB at 30k"
    )
    assert big_peak < small_peak * 1.5 + 5e6  # ten times the keys, no growth beyond a page


# ---- cold-review fixes: refusal state, database guards, bounded statements -------------------------------


async def test_a_refused_pass_keeps_phase_paging_and_counts_the_attempt(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine)
    job, result, _ = await _pass(engine, feed, list(range(20)))  # 80 of 100 missing: refused
    assert result.status == "failed" and not result.retryable
    st = await _state(engine, job.job_id)
    assert (st["phase"], st["live_count"], st["candidate_count"]) == ("paging", 100, 80)
    row = await _job(engine, job.job_id)
    assert (row["status"], row["attempts"]) == ("failed", 1)  # ended through JobStore.fail


async def test_a_refusal_followed_by_a_lease_reclaim_still_marks_nothing(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    feed = await _seeded(engine)

    async def crash_before_the_job_ends(*_: Any, **__: Any) -> bool:
        return (
            True  # (a no-op) the process dies after the refusal committed: the job stays 'running'
        )

    monkeypatch.setattr(store_mod.LandingStore, "fail_job", crash_before_the_job_ends)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(feed, _paged(list(range(20)), 25), **FC)
    first = await _run(engine, loader, job)
    assert first.status == "failed" and (await _state(engine, job.job_id))["phase"] == "paging"
    again = await _requeue_and_claim(engine, job, first.error)  # the reclaim
    second = await _run(engine, scripted_loader(feed, _paged(list(range(20)), 25), **FC), again)
    assert second.status == "failed" and not second.retryable
    assert not any((await _current(engine, feed)).values())
    assert (await _state(engine, job.job_id))["phase"] == "paging"


async def test_the_database_refuses_a_sweep_state_that_was_committed_unsafely(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """Backstop (CF002): even a state row in phase 'sweep' with too large a share marks nothing."""
    feed = await _seeded(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "INSERT INTO landing.full_compare_state (job_id, started_at, phase, seen_count, "
                "live_count, candidate_count) VALUES (:j, now(), 'sweep', 1, 100, 80)"
            ),
            {"j": job.job_id},
        )
        await conn.execute(
            text(
                "INSERT INTO landing.full_compare_seen (job_id, source_key) VALUES (:j, ''), (:j, 'k0')"
            ),
            {"j": job.job_id},
        )
        await conn.execute(
            text(
                "INSERT INTO landing.ingest_checkpoint (job_id, pages_done, rows_done) "
                "VALUES (:j, 1, 1)"
            ),
            {"j": job.job_id},
        )
    result = await _run(engine, scripted_loader(feed, _paged([], 1), **FC), job)
    assert result.status == "failed" and not result.retryable and "CF002" in (result.error or "")
    assert not any((await _current(engine, feed)).values())


async def test_seen_keys_lost_in_the_middle_of_the_sweep_restart_the_pass(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    feed, job, loader, gone = await _sweep_setup(engine, monkeypatch)

    async def lose_seen() -> None:
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text("DELETE FROM landing.full_compare_seen WHERE job_id = :j"), {"j": job.job_id}
            )

    probe = _SweepProbe(monkeypatch, 1, lose_seen)
    result = await _run(engine, loader, job, probe.after_tx)
    assert result.status == "succeeded"  # CF001 on slice two: the pass restarted, once
    st = await _state(engine, job.job_id)
    # the abandoned pass had already marked its first slice (3 keys); the new pass counts the rest
    assert (st["phase"], st["restarts"], st["deleted_count"]) == ("done", 1, len(gone) - 3)
    deleted = await _deleted_versions(engine, feed)
    assert [v[0] for v in deleted] == [_key(i) for i in gone]  # nothing wrongly marked, each once
    segments = await _rows(
        engine,
        "SELECT b.status FROM landing.ingest_job_batch jb JOIN landing.load_batch b "
        "USING (load_batch_id) WHERE jb.job_id = :j ORDER BY jb.segment",
        j=job.job_id,
    )
    assert segments == [("stopped",), ("succeeded",)]


async def test_a_restart_deletes_the_seen_keys_in_batches_one_transaction_each(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(store_mod, "FC_DELETE_BATCH", 20)
    feed = await _seeded(engine)
    keys = [i for i in range(100) if i != 11]
    crash = {"on": True}
    inner = _paged(keys, 20)

    def script(ctx: FetchContext) -> Page:
        if crash["on"] and ctx.page_token == "4":
            raise RuntimeError("source connection reset")
        return inner(ctx)

    job = await _enqueue_and_claim(engine, feed, "scheduled")
    first = await _run(engine, scripted_loader(feed, script, **FC), job)
    assert first.status == "failed" and await _seen_count(engine, job.job_id) == 80
    async with transaction(engine, "test") as conn:  # the sentinel is gone: the pass is lost
        await conn.execute(
            text("DELETE FROM landing.full_compare_seen WHERE job_id = :j AND source_key = ''"),
            {"j": job.job_id},
        )
    crash["on"] = False
    seen_deletes: list[int] = []
    afters: list[str | None] = []
    original = store_mod.LandingStore.fc_delete_seen_batch

    async def counted(store: Any, job_id: int, after: str | None = None) -> str | None:
        afters.append(after)
        more = await original(store, job_id, after)
        seen_deletes.append(job_id)
        return more

    monkeypatch.setattr(store_mod.LandingStore, "fc_delete_seen_batch", counted)
    again = await _requeue_and_claim(engine, job, first.error)
    second = await _run(engine, scripted_loader(feed, script, **FC), again)
    assert (
        second.status == "succeeded" and len(seen_deletes) == 5
    )  # 80 keys: 20 + 20 + 20 + 20, then an empty one
    # keyset: the sentinel is already gone, so the first batch starts at the front and each next
    # one resumes after the last key the previous one deleted (key order, text sort of "k...")
    assert afters[0] is None and all(a is not None for a in afters[1:])
    assert afters == sorted(afters, key=lambda k: (k is not None, k))
    assert (await _state(engine, job.job_id))["restarts"] == 1


async def test_a_key_too_long_for_the_seen_table_does_not_fail_the_pass(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine, 20)

    def script(ctx: FetchContext) -> Page:
        records = [_rec(i) for i in range(20)]
        records.append(SourceRecord("x" * 5000, {"v": 1}))  # rejected by the runner
        records.append(SourceRecord("   ", {"v": 1}))  # rejected
        return Page(records, None, "w1")

    job = await _enqueue_and_claim(engine, feed, "scheduled")
    result = await _run(engine, scripted_loader(feed, script, **FC), job)
    assert (result.status, result.rows_rejected) == ("succeeded", 2)
    assert await _seen_count(engine, job.job_id) == 20


async def test_no_full_feed_statement_runs_while_the_job_row_is_held(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sweep-start count is a sequence of key-range slices (bounded statements), and the seen
    check is a point probe: the one-shot full-feed function and the row count are never used."""
    from sqlalchemy import event

    _settings(monkeypatch, ingest_full_compare_sweep_batch=10)
    feed = await _seeded(engine)
    statements: list[str] = []

    def record(conn: Any, cursor: Any, statement: str, *a: Any) -> None:
        statements.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        _, result, _ = await _pass(engine, feed, [i for i in range(100) if i % 50 != 7])
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", record)
    assert result.status == "succeeded"
    assert not any("full_compare_candidates(" in s for s in statements)
    assert not any("SELECT count(*) FROM landing.full_compare_seen" in s for s in statements)
    slices = [s for s in statements if "count(*) AS scanned" in s]
    assert len(slices) == 11  # 100 keys in key ranges of 10, then the empty closing slice


async def test_a_full_compare_pass_ignores_the_cursor_and_start_watermark(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await _seeded(engine)  # leaves a stored cursor
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(feed, _paged(list(range(100)), 50), **FC)
    await _run(engine, loader, job)
    assert loader.calls[0].watermark is None


async def test_a_delta_checkpoint_is_reset_when_the_loader_becomes_full_compare(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    delta = scripted_loader(feed, _paged(list(range(100)), 20))
    crash = {"on": True}

    def flaky(ctx: FetchContext) -> Page:
        if crash["on"] and ctx.page_token == "2":
            raise RuntimeError("reset")
        return _paged(list(range(100)), 20)(ctx)

    first = await _run(engine, scripted_loader(feed, flaky), job)
    assert first.status == "failed" and delta is not None
    crash["on"] = False
    again = await _requeue_and_claim(engine, job, first.error)
    loader = scripted_loader(feed, _paged(list(range(100)), 20), **FC)  # now a full_compare loader
    second = await _run(engine, loader, again)
    assert second.status == "succeeded"
    assert loader.calls[0].page_token is None and loader.calls[0].progress_watermark is None
    assert (await _state(engine, job.job_id))["seen_count"] == 100


async def test_full_compare_is_refused_on_a_core_feed(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine, lands_in="core")
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    loader = scripted_loader(feed, _paged([1], 5), **FC)
    with pytest.raises(InvalidJobRequestError, match="landing"):
        await _run(engine, loader, job)
    assert loader.calls == []


# ---- job control log: honoured rows ----------------------------------------------------------------------


async def test_an_applied_pause_and_cancel_write_honoured_rows_with_the_requester(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _feed, job, loader, _gone = await _sweep_setup(engine, monkeypatch)

    async def pause() -> None:
        await control_job(engine, "ui/jane", job.job_id, "pause")

    probe = _SweepProbe(monkeypatch, 1, pause)
    assert (await _run(engine, loader, job, probe.after_tx)).status == "paused"
    rows = await _rows(
        engine,
        "SELECT action, outcome, actor FROM landing.ingest_job_control WHERE job_id = :j ORDER BY control_id",
        j=job.job_id,
    )
    assert rows == [("pause", "requested", "ui/jane"), ("pause", "honoured", "ui/jane")]


# ---- load_batch invariants ---------------------------------------------------------------------------------


async def test_every_closed_batch_has_finished_at_from_the_database_clock(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """status <> 'running' implies finished_at IS NOT NULL and finished_at >= started_at, for every way
    the runner closes a batch: succeeded, failed, stopped (pause), lease lost."""
    _feed, job, loader, _ = await _sweep_setup(engine, monkeypatch)
    paused_probe = _SweepProbe(
        monkeypatch, 1, lambda: control_job(engine, "op", job.job_id, "pause")
    )
    paused = await _run(engine, loader, job, paused_probe.after_tx)
    assert paused.status == "paused"  # 'stopped'

    failed_feed = await register_feed(engine)
    failed_job = await _enqueue_and_claim(engine, failed_feed, "scheduled")

    def boom(ctx: FetchContext) -> Page:
        raise RuntimeError("source down")

    failed = await _run(engine, scripted_loader(failed_feed, boom, **FC), failed_job)
    assert failed.status == "failed"  # 'failed'

    lost_feed = await register_feed(engine)
    lost_job = await _enqueue_and_claim(engine, lost_feed, "scheduled")

    async def lose_lease() -> None:
        async with transaction(engine, "t") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET lease_until = now() - interval '1 minute' "
                    "WHERE job_id = :j"
                ),
                {"j": lost_job.job_id},
            )
            await JobStore(conn).reclaim_expired()

    lost_probe = _SweepProbe(monkeypatch, 0, lose_lease)
    lost = await _run(
        engine, scripted_loader(lost_feed, _paged([1, 2], 1), **FC), lost_job, lost_probe.after_tx
    )
    assert lost.status == "lost"  # 'lease lost'

    bad = await _rows(
        engine,
        "SELECT status, load_batch_id FROM landing.load_batch WHERE load_batch_id IN "
        "(SELECT load_batch_id FROM landing.load_batch WHERE load_batch_id >= :first) "
        "AND ((status = 'running') <> (finished_at IS NULL) OR finished_at < started_at)",
        first=min(b for b in (paused.load_batch_id, failed.load_batch_id, lost.load_batch_id) if b),
    )
    assert bad == []
    closed = await _rows(
        engine,
        "SELECT status FROM landing.load_batch WHERE load_batch_id = ANY(:ids) ORDER BY status",
        ids=[b for b in (paused.load_batch_id, failed.load_batch_id, lost.load_batch_id) if b],
    )
    assert {r[0] for r in closed} >= {"stopped", "failed"}


# ---- keyset delete of the seen keys ------------------------------------------------------------------------


async def test_delete_seen_batches_resume_after_the_last_deleted_key_and_touch_only_their_job(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(store_mod, "FC_DELETE_BATCH", 10)
    feed = await register_feed(engine)
    job = await _enqueue_and_claim(engine, feed, "scheduled")
    other = await _enqueue_and_claim(engine, await register_feed(engine), "scheduled")
    keys = [f"k{i:02d}" for i in range(24)]  # plus the sentinel: 25 rows
    async with sql_unit_of_work(engine)("test") as store:
        for j in (job, other):
            await store.fc_begin(j.job_id)
            await store.fc_add_seen(j.job_id, keys, first_page=True)

    returned: list[str | None] = []
    after: str | None = None
    while True:
        async with sql_unit_of_work(engine)("test") as store:
            after = await store.fc_delete_seen_batch(job.job_id, after)
        returned.append(after)
        if after is None:
            break
    # 25 rows in key order (the sentinel first): 10 + 10 + 5; each batch returns its own last key
    assert returned == ["k08", "k18", None]
    assert await _seen_count(engine, job.job_id) == 0
    assert await _seen_count(engine, other.job_id) == 24  # another job's keys are untouched
