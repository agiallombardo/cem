"""Worker orchestration: claim -> run -> heartbeat -> complete/retry/fail, lease loss, shutdown."""

from __future__ import annotations

import asyncio
import itertools
import re
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import structlog
from pydantic import ValidationError
from structlog.testing import capture_logs

from cem.config import Settings
from cem.ingestion import worker as worker_mod
from cem.ingestion.errors import FeedDisabledError, FeedNotRegisteredError
from cem.ingestion.registry import UnknownLoaderError
from cem.ingestion.runner import RunResult
from cem.ingestion.store import LEASE_RENEWED, JobRow
from cem.ingestion.worker import (
    DEFER_ALERT_S,
    Worker,
    _BeatHealth,
    _Deferral,
    _JobOutcome,
    _RefillState,
    new_worker_id,
)
from tests.unit.fakes import PagedLoader, World, rec
from tests.unit.fakes_orchestration import FakeJobDB


def settings(**kw: Any) -> Settings:
    base: dict[str, Any] = dict(
        ingest_lease_s=60, ingest_heartbeat_s=0.01, ingest_poll_s=0.01, ingest_bundle_max=5,
        ingest_retry_base_s=10, ingest_retry_max_s=100, ingest_shutdown_grace_s=0.05,
        db_pool_size=30,
    )  # fmt: skip
    base.update(kw)
    return Settings(_env_file=None, **base)  # type: ignore[call-arg]


class StubPool:
    def session_for(self, loader_cls: type) -> None:
        return None

    async def aclose(self) -> None:
        pass


def make_worker(db: FakeJobDB, uow: Any = None, **kw: Any) -> Worker:
    s = kw.pop("settings", None) or settings()
    return Worker(None, s, StubPool(), uow, worker_id="w", jobs=db.tx, **kw)  # type: ignore[arg-type]


def ok(status: str = "succeeded", **kw: Any) -> RunResult:
    base: dict[str, Any] = dict(
        load_batch_id=1, status=status, rows_received=0, rows_changed=0, rows_rejected=0,
        watermark_to=None, error=None,
    )  # fmt: skip
    base.update(kw)
    return RunResult(**base)


def stub_execute(monkeypatch: pytest.MonkeyPatch, fn: Any) -> list[int]:
    ran: list[int] = []

    async def _execute(self: Worker, job: JobRow) -> RunResult:
        ran.append(job.job_id)
        return await fn(job)

    monkeypatch.setattr(Worker, "_execute", _execute)
    return ran


# ---- worker id ------------------------------------------------------------------------------


def test_worker_id_is_unique_per_process_and_used_per_slot() -> None:
    a, b = new_worker_id(), new_worker_id()
    assert a != b
    assert re.fullmatch(r".+:\d+:[0-9a-f]{8}", a)
    w = Worker(None, settings(), StubPool(), worker_id=a, jobs=FakeJobDB().tx)  # type: ignore[arg-type]
    assert w.owner_for(0) == f"{a}:0" and w.owner_for(1) == f"{a}:1"
    assert Worker(None, settings(), StubPool(), jobs=FakeJobDB().tx).worker_id != w.worker_id  # type: ignore[arg-type]


async def test_claims_use_the_slot_owner(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        assert job.lease_owner == "w:0"
        return ok()

    stub_execute(monkeypatch, fn)
    await make_worker(db).run(once=True)
    assert db.claims[0] == ("w:0", 1)


# ---- heartbeat settings ---------------------------------------------------------------------


def test_heartbeat_must_be_well_inside_the_lease() -> None:
    Settings(_env_file=None, ingest_lease_s=120, ingest_heartbeat_s=40)  # type: ignore[call-arg]
    with pytest.raises(ValidationError, match="LEASE_S / 3"):
        Settings(_env_file=None, ingest_lease_s=120, ingest_heartbeat_s=41)  # type: ignore[call-arg]
    d = Settings(_env_file=None)  # type: ignore[call-arg]
    assert d.ingest_heartbeat_s * 3 <= d.ingest_lease_s  # defaults: 30s beat on a 120s lease


async def test_heartbeat_renews_the_lease_while_a_job_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)
    release = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        await release.wait()
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db)
    run = asyncio.create_task(w.run(once=True))
    for _ in range(200):
        if len(db.heartbeats) >= 2:
            break
        await asyncio.sleep(0.01)
    release.set()
    await run
    assert len(db.heartbeats) >= 2
    before = datetime.now(UTC)
    for owner, ids, until in db.heartbeats:  # the fake adds the lease to ITS clock (the database's)
        assert (owner, ids) == ("w:0", [1])
        assert until > before + timedelta(seconds=50)  # renewed to ~now + lease (60s)


async def test_heartbeat_stops_when_the_bundle_is_done(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        return ok()

    stub_execute(monkeypatch, fn)
    await make_worker(db).run(once=True)
    n = len(db.heartbeats)
    await asyncio.sleep(0.05)
    assert len(db.heartbeats) == n


# ---- complete / retry / fail ----------------------------------------------------------------


async def test_success_leaves_the_row_to_the_runner(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        return ok()

    ran = stub_execute(monkeypatch, fn)
    await make_worker(db).run(once=True)
    assert ran == [1]
    assert db.refused == [] and db.jobs[1].last_error is None
    assert db.status(1) == "running"  # the runner's end_job (not the worker) ends it


async def test_retryable_failure_is_requeued_with_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1, max_attempts=5)

    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="RuntimeError: boom")

    stub_execute(monkeypatch, fn)
    t0 = datetime.now(UTC)
    await make_worker(db).run(once=True)
    r = db.jobs[1]
    assert (r.status, r.last_error, r.lease_owner) == ("queued", "RuntimeError: boom", None)
    assert r.not_before is not None
    delay = (r.not_before - t0).total_seconds()
    assert 5 <= delay <= 10.5  # attempt 1: base 10s, jitter in [ceiling/2, ceiling]


async def test_a_deferred_run_is_requeued_with_a_delay_and_costs_no_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """N3: a shadow run whose partition lock timed out behind a purge is deferred: requeued with a
    backoff delay, no attempt counted, however often it repeats (max_attempts=1 would fail a real
    failure at once)."""
    db = FakeJobDB()
    db.add(1, max_attempts=1)

    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="busy", deferred=True)

    stub_execute(monkeypatch, fn)
    w = make_worker(db)
    for n in range(5):
        db.jobs[1].not_before = None
        t0 = datetime.now(UTC)
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
        r = db.jobs[1]
        assert (r.status, r.attempts, r.last_error, r.lease_owner) == ("queued", 0, "busy", None)
        ceiling = min(100, 10 * 2**n)  # base 10s doubling per consecutive deferral, capped at 100s
        assert r.not_before is not None
        assert ceiling / 2 <= (r.not_before - t0).total_seconds() <= ceiling + 0.5
    assert db.refused == []


async def test_a_job_deferred_for_over_an_hour_is_logged_at_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The deferral count lives in the worker; the delays the worker imposed add up (a job whose
    deferrals total more than an hour logs ``job_deferred`` at ERROR, shorter ones at WARNING); any
    other outcome resets the count."""
    monkeypatch.setattr(worker_mod, "backoff_delay", lambda *a: timedelta(seconds=2000))
    db = FakeJobDB()
    db.add(1)
    results = [ok("failed", error="busy", deferred=True)] * 3 + [ok()]
    now = [0.0]

    async def fn(job: JobRow) -> RunResult:
        return results.pop(0)

    stub_execute(monkeypatch, fn)
    w = make_worker(db, clock=lambda: now[0])
    with captured() as events:
        for t in (0.0, 2000.0, 4000.0):
            now[0], db.jobs[1].not_before = t, None
            await w.run_bundle("w:0", await w.claim_bundle("w:0"))
        now[0], db.jobs[1].not_before = 4100.0, None
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))  # succeeds: the count is dropped
    deferred = named(events, "job_deferred")
    assert [e["log_level"] for e in deferred] == ["warning", "warning", "error"]
    assert [e["deferrals"] for e in deferred] == [1, 2, 3]
    assert [e["deferred_for_s"] for e in deferred] == [0, 2000, 4000]
    assert w._deferrals == {}


async def test_a_pause_or_a_wait_between_deferrals_is_not_deferral_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the delay the worker imposed counts: a job deferred, then paused (or queued behind other
    work) for hours and deferred again is not "deferred for over an hour"."""
    monkeypatch.setattr(worker_mod, "backoff_delay", lambda *a: timedelta(seconds=60))
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="busy", deferred=True)

    stub_execute(monkeypatch, fn)
    now = [0.0]
    w = make_worker(db, clock=lambda: now[0])
    with captured() as events:
        for t in (0.0, 5 * 3600.0, 10 * 3600.0):  # paused five hours between the deferrals
            now[0], db.jobs[1].not_before = t, None
            await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    deferred = named(events, "job_deferred")
    assert [e["log_level"] for e in deferred] == ["warning"] * 3
    assert [e["deferred_for_s"] for e in deferred] == [0, 60, 120]


async def test_max_attempts_counts_failed_attempts_not_claims(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """max_attempts=2 allows exactly two failed runs; claiming costs nothing."""
    db = FakeJobDB()
    db.add(1, max_attempts=2)

    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="RuntimeError: boom")

    stub_execute(monkeypatch, fn)
    w = make_worker(db)
    jobs = await w.claim_bundle("w:0")
    assert db.jobs[1].attempts == 0  # claimed: still no attempt counted
    await w.run_bundle("w:0", jobs)
    assert (db.status(1), db.jobs[1].attempts) == ("queued", 1)  # first failure: retry
    db.jobs[1].not_before = None
    jobs = await w.claim_bundle("w:0")
    assert jobs[0].attempts == 1
    await w.run_bundle("w:0", jobs)
    assert (db.status(1), db.jobs[1].attempts) == ("failed", 2)  # second failure: final


async def test_failure_on_the_last_attempt_is_final(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1, max_attempts=1)

    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="RuntimeError: boom")

    stub_execute(monkeypatch, fn)
    await make_worker(db).run(once=True)
    assert (db.status(1), db.jobs[1].last_error) == ("failed", "RuntimeError: boom")


async def test_non_retryable_failure_is_not_requeued(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="bad", retryable=False)

    stub_execute(monkeypatch, fn)
    await make_worker(db).run(once=True)
    assert db.status(1) == "running" and db.refused == []  # nothing written by the worker


async def test_unregistered_loader_fails_the_job_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)

    def no_loader(ss: str, entity: str) -> Any:
        raise UnknownLoaderError(f"no loader registered for {ss}/{entity}")

    monkeypatch.setattr(worker_mod, "get_loader", no_loader)
    await make_worker(db).run(once=True)
    assert db.status(1) == "failed" and "no loader registered" in (db.jobs[1].last_error or "")


async def test_an_invalid_job_request_fails_the_job_at_once_without_a_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """InvalidJobRequestError (a request the framework refuses, e.g. full_compare on a 'core' feed)
    cannot succeed on a retry: the job fails now, no backoff."""
    from cem.ingestion.errors import InvalidJobRequestError

    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        raise InvalidJobRequestError("full_compare needs a lands_in = 'landing' feed")

    stub_execute(monkeypatch, fn)
    with capture_logs() as events:
        await make_worker(db).run(once=True)
    assert db.status(1) == "failed" and db.jobs[1].attempts == 1
    assert "full_compare" in (db.jobs[1].last_error or "")
    (done,) = [e for e in events if e["event"] == "job_completed"]
    assert (done["result"], done["error_code"]) == ("failed", "invalid_job_request")
    assert not [e for e in events if e["event"] in ("job_crashed", "job_retry")]


async def test_disabled_feed_is_released_at_no_cost(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        db.unclaimable.add(job.job_id)  # the claim SQL skips jobs of a disabled feed
        raise FeedDisabledError("feed salesforce/account is off or retired")

    stub_execute(monkeypatch, fn)
    await make_worker(db, settings=settings(ingest_poll_s=0.01)).run(once=True)
    assert db.status(1) == "queued" and db.jobs[1].attempts == 0  # waits; costs nothing


# ---- one failing job does not kill siblings ------------------------------------------------


async def test_an_unexpected_crash_in_one_job_leaves_siblings_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    for i in (1, 2, 3):
        db.add(i)
    done: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 1:
            raise RuntimeError("loader blew up outside the runner")
        await asyncio.sleep(0.02)
        done.append(job.job_id)
        return ok()

    stub_execute(monkeypatch, fn)
    await make_worker(db).run(once=True)
    assert sorted(done) == [2, 3]


async def test_a_failing_requeue_in_one_job_leaves_siblings_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    for i in (1, 2):
        db.add(i)
    db.fail_ops["requeue"] = ConnectionError("db down")  # hits whichever requeues first
    done: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 1:
            return ok("failed", error="x")
        await asyncio.sleep(0.02)
        done.append(job.job_id)
        return ok()

    stub_execute(monkeypatch, fn)
    await make_worker(db).run(once=True)
    assert done == [2]  # job 1's lease is left to expire and be reclaimed


# ---- lease loss -----------------------------------------------------------------------------


async def test_lease_loss_between_pages_stops_the_runner_and_writes_nothing_more(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real runner: the lease is reclaimed while page 2 is fetched; the job stops after that page,
    never ends the job, and the worker records nothing for it."""
    db = FakeJobDB()
    db.add(1)
    world = World()
    world.job_owner = "w:0"
    loaders: list[PagedLoader] = []

    def on_fetch(index: int, ctx: Any) -> None:
        if index == 1:
            world.job_owner = "someone-else"  # reclaimed while we were fetching page 2

    class L(PagedLoader):
        def __init__(self) -> None:
            super().__init__([[rec("a")], [rec("b")], [rec("c")], [rec("d")]], on_fetch=on_fetch)
            loaders.append(self)

    monkeypatch.setattr(worker_mod, "get_loader", lambda ss, e: L)
    await make_worker(db, world.uow()).run(once=True)

    assert len(loaders[0].seen) == 2  # pages 3 and 4 were never fetched
    assert world.ended == []  # no end_job from the stale worker
    assert not any("cursor" in e for e in world.events)
    assert db.refused == [] and db.status(1) == "running"  # no requeue/fail attempted either


async def test_unrenewable_lease_cancels_only_that_job(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)
    db.add(2)
    started = asyncio.Event()
    cancelled: list[int] = []
    release = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        started.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            cancelled.append(job.job_id)
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    run = asyncio.create_task(make_worker(db).run(once=True))
    await started.wait()
    await asyncio.sleep(0.005)
    db.steal(1)  # the next heartbeat will not return job 1
    for _ in range(200):
        if cancelled:
            break
        await asyncio.sleep(0.01)
    release.set()
    await run
    assert cancelled == [1]
    assert db.refused == []  # the cancelled job wrote nothing


async def test_no_heartbeat_for_a_whole_lease_fences_the_bundle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    db.always_fail_ops["heartbeat"] = ConnectionError("db down")
    cancelled = asyncio.Event()
    now = [0.0]

    async def fn(job: JobRow) -> RunResult:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, clock=lambda: now[0])
    run = asyncio.create_task(w.run(once=True))
    await asyncio.sleep(0.05)
    assert not cancelled.is_set()  # failing beats alone, inside the lease, do not stop the job
    now[0] = 61.0  # a full lease (60s) without a successful renewal
    await asyncio.wait_for(cancelled.wait(), 2)
    await run


# ---- shutdown -------------------------------------------------------------------------------


async def test_stop_before_start_requeues_claimed_unstarted_jobs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    db.add(2)

    async def fn(job: JobRow) -> RunResult:
        raise AssertionError("must not start")

    ran = stub_execute(monkeypatch, fn)
    w = make_worker(db)
    jobs = await w.claim_bundle("w:0")
    stop = asyncio.Event()
    stop.set()
    await w.run_bundle("w:0", jobs, stop)
    assert ran == []
    assert (db.status(1), db.status(2)) == ("queued", "queued")
    assert db.jobs[1].lease_owner is None
    assert (db.jobs[1].attempts, db.jobs[2].attempts) == (
        0,
        0,
    )  # claiming and releasing cost nothing


async def test_stop_lets_a_job_finish_its_page_within_the_grace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    stop = asyncio.Event()
    finished: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        stop.set()
        await asyncio.sleep(0.02)  # well inside the 0.5s grace
        finished.append(job.job_id)
        return ok()

    stub_execute(monkeypatch, fn)
    s = settings(ingest_shutdown_grace_s=0.5)
    await asyncio.wait_for(make_worker(db, settings=s).run(once=False, stop=stop), 2)
    assert finished == [1]


async def test_stop_cancels_jobs_that_outlast_the_grace_and_releases_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    stop = asyncio.Event()
    cancelled: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        stop.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.append(job.job_id)
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    with capture_logs() as events:
        await asyncio.wait_for(make_worker(db).run(stop=stop), 2)
    assert cancelled == [1]
    # The runner closed the batch while unwinding; the job goes back to 'queued' at once (owner
    # fenced, no attempt) instead of waiting for its lease to expire and a reclaim to cost one.
    assert (db.status(1), db.jobs[1].attempts, db.jobs[1].lease_owner) == ("queued", 0, None)
    assert db.refused == []
    assert db.released_after_cancel == [1]  # the one-transaction release that also closes batches
    (done,) = [e for e in events if e["event"] == "job_completed"]
    assert (done["result"], done["outcome"]) == ("cancelled", "cancelled")  # how the run ended
    (released,) = [e for e in events if e["event"] == "job_released"]
    assert released["reason"] == "shutdown_cancelled"


async def test_a_lost_lease_is_not_released(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cancelled by the heartbeat because the job is no longer ours: nothing to give back."""
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        db.steal(1)
        await asyncio.sleep(30)
        return ok()

    stub_execute(monkeypatch, fn)
    await asyncio.wait_for(make_worker(db, settings=settings(ingest_poll_s=0.01)).run(once=True), 2)
    assert db.refused == [] and db.jobs[1].lease_owner == "other-worker"
    assert db.status(1) == "running"


async def test_a_failing_release_after_a_shutdown_cancel_still_ends_the_job_quietly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    db.always_fail_ops["release"] = RuntimeError("db gone")
    stop = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        stop.set()
        await asyncio.sleep(30)
        return ok()

    stub_execute(monkeypatch, fn)
    with capture_logs() as events:
        await asyncio.wait_for(make_worker(db).run(stop=stop), 2)
    assert db.status(1) == "running"  # the lease expires and a reclaim handles it, as before
    assert [e["event"] for e in events if e["log_level"] == "error"] == ["job_release_failed"]


async def test_idle_worker_stops_promptly(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    stop = asyncio.Event()
    w = make_worker(db, settings=settings(ingest_poll_s=30))
    run = asyncio.create_task(w.run(2, stop=stop))
    await asyncio.sleep(0.02)
    stop.set()
    await asyncio.wait_for(run, 1)


# ---- concurrency ----------------------------------------------------------------------------


@pytest.mark.parametrize("concurrency", [1, 2, 3])
async def test_concurrency_limits_bundles_in_flight(
    monkeypatch: pytest.MonkeyPatch, concurrency: int
) -> None:
    db = FakeJobDB()
    for i in range(1, 10):
        db.add(i)
    in_flight = peak = 0
    done: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0.02)
        in_flight -= 1
        done.append(job.job_id)
        # mark finished so the fake queue does not hand it out again
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    await make_worker(db, settings=settings(ingest_bundle_max=1)).run(concurrency, once=True)
    assert sorted(done) == list(range(1, 10))  # everything ran
    assert peak == concurrency  # bundle size 1: jobs in flight == bundles in flight
    assert {owner for owner, _ in db.claims} == {f"w:{i}" for i in range(concurrency)}


async def test_a_bundle_is_one_source_system_up_to_bundle_max(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    for i in (1, 2, 3):
        db.add(i, source_system="salesforce")
    db.add(4, source_system="servicenow", priority=50)

    async def fn(job: JobRow) -> RunResult:
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    await make_worker(db, settings=settings(ingest_bundle_max=2)).run(once=True)
    assert [n for _, n in db.claims if n] == [2, 1, 1]


async def test_a_finished_job_is_replaced_by_more_due_jobs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One long job must not leave the bundle's other places idle: as the short ones end, more due
    jobs (the same system's first, then the lowest-priority other system's, through the global
    claim) are claimed into their places, never above bundle_max."""
    db = FakeJobDB()
    db.add(1, source_system="salesforce", priority=300)  # the long one
    for i in (2, 3, 4, 5):
        db.add(i, source_system="salesforce")
    db.add(
        6, source_system="servicenow", source_system_id=20, priority=1
    )  # lowest priority of all: refilled last
    release = asyncio.Event()
    in_flight = peak = 0
    finished_while_long_runs: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            if job.job_id == 1:
                await release.wait()
            else:
                await asyncio.sleep(0.01)
                finished_while_long_runs.append(job.job_id)
                db.jobs[job.job_id].status = "succeeded"
                if len(finished_while_long_runs) == 4:
                    release.set()
            return ok()
        finally:
            in_flight -= 1

    ran = stub_execute(monkeypatch, fn)
    await asyncio.wait_for(
        make_worker(db, settings=settings(ingest_bundle_max=2)).run(once=True), 5
    )
    # 1 + 2 claimed first; 3, 4, 5 refilled one place at a time while job 1 was still running
    assert sorted(finished_while_long_runs[:4]) == [2, 3, 4, 5] and ran[:2] == [1, 2]
    assert peak == 2  # never above ingest_bundle_max
    assert [n for _, n in db.claims][:4] == [2, 1, 1, 1]
    assert ran.index(6) > ran.index(5)  # lowest priority: after the same-system jobs


async def test_no_refill_once_the_worker_is_stopping(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    for i in (1, 2, 3):
        db.add(i)
    stop = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        stop.set()
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    ran = stub_execute(monkeypatch, fn)
    await make_worker(db, settings=settings(ingest_bundle_max=1)).run(stop=stop)
    assert ran == [1] and db.status(2) == "queued"  # nothing was claimed after the stop


async def test_a_refill_claim_error_is_logged_and_does_not_end_the_bundle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    for i in (1, 2):
        db.add(i)
    stop = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 1:
            db.fail_ops["claim"] = ConnectionError("db blip")  # the refill after job 1 fails
        else:
            stop.set()
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    ran = stub_execute(monkeypatch, fn)
    with captured() as events:
        await asyncio.wait_for(
            make_worker(db, settings=settings(ingest_bundle_max=1)).run(stop=stop), 3
        )
    assert ran == [1, 2]  # job 2 came from the slot's own next claim
    assert any(e["event"] == "claim_failed" and e.get("refill") for e in events)


async def test_heartbeat_does_not_mark_a_job_that_ended_during_the_await_as_lost() -> None:
    from contextlib import asynccontextmanager, suppress

    w = make_worker(FakeJobDB(), settings=settings(ingest_heartbeat_s=0.001))
    active = {1: 1}

    class Store:
        async def heartbeat(self, owner: str, ids: list[int], lease_s: float) -> set[int]:
            active.pop(1)  # the job ended (and left ``active``) while the renewal was awaited
            return set()  # ... so the renewal does not list it

    @asynccontextmanager
    async def jobs(owner: str) -> Any:
        yield Store()

    w._jobs = jobs  # type: ignore[assignment]
    cancelled: list[int] = []
    w._cancel = lambda tasks, job_id: cancelled.append(job_id)  # type: ignore[method-assign,assignment]
    task = asyncio.create_task(w._heartbeat("w:0", active, {}))
    await asyncio.sleep(0.05)
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task
    assert w._lost == set() and cancelled == []


async def test_heartbeat_does_not_cancel_a_job_re_claimed_during_the_await() -> None:
    """N4: a refill can claim the same job id again while a renewal for its previous run is in
    flight; the renewal does not list it, but the new run (a newer generation) is not lost."""
    from contextlib import asynccontextmanager, suppress

    w = make_worker(FakeJobDB(), settings=settings(ingest_heartbeat_s=0.001))
    active = {1: 1}

    class Store:
        async def heartbeat(self, owner: str, ids: list[int], lease_s: float) -> set[int]:
            if active[1] == 1:
                active[1] = 2  # released and claimed again while the renewal was awaited
                return set()
            return {1}

    @asynccontextmanager
    async def jobs(owner: str) -> Any:
        yield Store()

    w._jobs = jobs  # type: ignore[assignment]
    cancelled: list[int] = []
    w._cancel = lambda tasks, job_id: cancelled.append(job_id)  # type: ignore[method-assign,assignment]
    task = asyncio.create_task(w._heartbeat("w:0", active, {}))
    await asyncio.sleep(0.01)
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task
    assert w._lost == set() and cancelled == []


async def test_a_refill_claims_any_source_system_and_reclaims_while_a_long_job_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P4/N4: with a long job holding one place, a finished sibling's place is refilled from the
    global priority-ordered claim (here a job of ANOTHER system, nothing of the bundle's own is
    due) after reclaim_expired(), without waiting for the long job to end."""
    db = FakeJobDB()
    db.add(1, source_system="salesforce", priority=300)  # the long one
    db.add(2, source_system="salesforce", priority=200)
    db.add(3, source_system="servicenow", source_system_id=20, priority=50)
    release = asyncio.Event()
    ran_while_long: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 1:
            await release.wait()
        else:
            ran_while_long.append(job.job_id)
            db.jobs[job.job_id].status = "succeeded"
            if job.job_id == 3:
                release.set()
        return ok()

    ran = stub_execute(monkeypatch, fn)
    await asyncio.wait_for(
        make_worker(db, settings=settings(ingest_bundle_max=2)).run(once=True), 5
    )
    assert ran_while_long == [2, 3]  # job 3 ran while job 1 was still running
    assert ran[:3] == [1, 2, 3]
    assert db.reclaims >= 3  # the initial claim and each refill reclaim first


async def test_a_refill_does_not_reclaim_its_own_slots_lapsed_job_and_run_it_twice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """W1: job 1's DB lease lapsed mid-fetch (its heartbeat has not come round). When sibling job 2
    ends, the refill's reclaim must not take job 1 back and the claim must not hand it to the same
    slot as a second concurrent run."""
    db = FakeJobDB()
    db.add(1, priority=300)
    db.add(2)
    release = asyncio.Event()
    running: dict[int, int] = {}
    peak: dict[int, int] = {}
    started: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        started.append(job.job_id)
        running[job.job_id] = running.get(job.job_id, 0) + 1
        peak[job.job_id] = max(peak.get(job.job_id, 0), running[job.job_id])
        try:
            if job.job_id == 1:
                db.jobs[1].lease_until = datetime.now(UTC) - timedelta(seconds=5)  # lapsed
                await release.wait()
                db.jobs[1].status = "succeeded"
            else:
                await asyncio.sleep(0.05)
                db.jobs[job.job_id].status = "succeeded"
            return ok()
        finally:
            running[job.job_id] -= 1

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=settings(ingest_bundle_max=2, ingest_heartbeat_s=15))
    run = asyncio.create_task(w.run(once=True))
    await asyncio.sleep(0.3)  # job 2 ended, the refill ran (a poll tick or two)
    release.set()
    await asyncio.wait_for(run, 3)
    assert started.count(1) == 1 and peak[1] == 1  # one run of job 1, never two at once
    assert db.reclaimed == [] and db.jobs[1].attempts == 0


async def test_a_job_id_that_is_still_running_is_never_spawned_twice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """W1(b): a claim that returns a job id with a live task is released (owner-fenced, no
    attempt) and logged, not run alongside the first run."""
    from tests.unit.fakes_orchestration import FakeJobStore

    db = FakeJobDB()
    db.add(1, priority=300)
    db.add(2)
    release = asyncio.Event()
    running = peak = 0

    async def fn(job: JobRow) -> RunResult:
        nonlocal running, peak
        if job.job_id == 1:
            running += 1
            peak = max(peak, running)
            try:
                await release.wait()
            finally:
                running -= 1
        else:
            db.jobs[2].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    real_claim = FakeJobStore.claim
    calls = [0]

    async def claim(
        self: FakeJobStore, owner: str, lease_s: float, limit: int, exclude_ids: Any = ()
    ) -> list[JobRow]:
        calls[0] += 1
        if calls[0] == 2:  # the refill after job 2: wrongly returns the running job 1 again
            return [db.jobs[1].row]
        return await real_claim(self, owner, lease_s, limit, exclude_ids)

    monkeypatch.setattr(FakeJobStore, "claim", claim)
    w = make_worker(db, settings=settings(ingest_bundle_max=2))
    with captured() as events:
        run = asyncio.create_task(w.run(once=True))
        await asyncio.sleep(0.2)
        release.set()
        await asyncio.wait_for(run, 3)
    assert peak == 1  # never two runs of job 1 at once
    assert named(events, "job_claimed_twice")[0]["job_id"] == 1
    assert named(events, "job_claimed_twice")[0]["log_level"] == "warning"  # caught, not a breach
    assert ("release", 1) not in db.refused  # the release was ours to make


async def test_a_later_due_job_of_another_system_is_claimed_within_a_poll_while_a_long_job_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P4: free places refill on the poll tick, not only when a job ends: one long job in the
    bundle must not keep a later-due job (another system) waiting until it ends."""
    db = FakeJobDB()
    db.add(1, source_system="salesforce", priority=300)  # the long one
    due_at = datetime.now(UTC) + timedelta(seconds=0.15)
    db.add(2, source_system="servicenow", source_system_id=20, priority=50).not_before = due_at
    release = asyncio.Event()
    lag: list[float] = []

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 1:
            await release.wait()
        else:
            lag.append((datetime.now(UTC) - due_at).total_seconds())
            db.jobs[2].status = "succeeded"
            release.set()
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=settings(ingest_bundle_max=2, ingest_poll_s=0.05))
    await asyncio.wait_for(w.run(once=True), 3)  # never ends if the refill waits for job 1
    assert 0 <= lag[0] < 0.5  # about one poll interval after it became due


async def test_a_refill_is_skipped_while_heartbeats_are_failing_and_only_stale_jobs_are_fenced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """X3: a claim proves the database reachable, not that leases can be renewed. While the
    heartbeat is failing (no success for two intervals) the freed place is NOT refilled; the fence
    cancels only the job whose lease was not proven for a whole lease (job 1)."""
    db = FakeJobDB()
    for i in (1, 2, 3):
        db.add(i, priority=400 - i)
    db.always_fail_ops["heartbeat"] = ConnectionError("db down")
    now = [0.0]
    ran_while_failing: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 2:
            now[0] = 100.0  # more than a lease (60s) passes, then the place is up for a refill
            db.jobs[2].status = "succeeded"
            return ok()
        if job.job_id == 3:
            ran_while_failing.append(3)
            db.jobs[3].status = "succeeded"
            return ok()
        await asyncio.sleep(30)  # job 1 runs until fenced
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(
        db, clock=lambda: now[0], settings=settings(ingest_bundle_max=2, ingest_heartbeat_s=0.2)
    )
    with captured() as events:
        await asyncio.wait_for(w.run(once=True), 3)
    assert named(events, "lease_expired_unrenewed")[0]["job_ids"] == [1]
    assert completed(events, 1)["result"] == "lost"
    assert not named(events, "bundle_refilled")  # skipped while the heartbeat was failing
    assert db.jobs[3].attempts == 0  # and 3 ran later in the slot's own next bundle, no attempt


async def test_a_job_claimed_after_the_last_good_heartbeat_is_not_fenced_for_older_failures() -> (
    None
):
    """X3: in a flapping outage the per-job proof time protects a fresh claim: job 1 was last
    proven at t=0 (a lease ago: fenced), job 2 was claimed at t=95 (fresh lease: kept, no
    attempt, nothing cancelled)."""
    from contextlib import asynccontextmanager, suppress

    db = FakeJobDB()
    db.add(1)
    db.add(2)
    w = make_worker(db, clock=lambda: 100.0, settings=settings(ingest_heartbeat_s=0.001))
    active = {1: 1, 2: 2}
    proven = {1: 0.0, 2: 95.0}

    class Store:
        async def heartbeat(self, owner: str, ids: list[int], lease_s: float) -> set[int]:
            raise ConnectionError("db down")

    @asynccontextmanager
    async def jobs(owner: str) -> Any:
        yield Store()

    w._jobs = jobs  # type: ignore[assignment]
    cancelled: list[int] = []
    w._cancel = lambda tasks, job_id: cancelled.append(job_id)  # type: ignore[method-assign,assignment]
    task = asyncio.create_task(w._heartbeat("w:0", active, {}, _BeatHealth(0.0), proven))
    await asyncio.sleep(0.05)
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task
    assert set(cancelled) == {1}
    assert w._lost == {(1, 1)}
    assert db.jobs[2].attempts == 0 and db.refused == []


async def test_an_abandoned_own_slot_row_is_reclaimed_by_the_refill_and_a_live_id_is_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """X2: job 2's requeue write fails (job_crashed): its row stays 'running' under this slot's
    owner with a lapsed lease. The refill reclaims it while long job 1 (also lapsed, still running
    here) is left alone."""
    db = FakeJobDB()
    db.add(1, priority=300)  # the long one
    db.add(2, priority=200)
    release = asyncio.Event()
    calls: dict[int, int] = {}
    started: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        started.append(job.job_id)
        calls[job.job_id] = calls.get(job.job_id, 0) + 1
        if job.job_id == 1:
            db.jobs[1].lease_until = datetime.now(UTC) - timedelta(seconds=5)  # lapsed, live
            await release.wait()
            db.jobs[1].status = "succeeded"
            return ok()
        if calls[2] == 1:
            db.fail_ops["requeue"] = ConnectionError("db blip")  # the write below raises
            db.jobs[2].lease_until = datetime.now(UTC) - timedelta(seconds=5)
            return ok(status="failed", error="RuntimeError: x", retryable=True)
        db.jobs[2].status = "succeeded"
        release.set()
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=settings(ingest_bundle_max=2, ingest_heartbeat_s=15))
    await asyncio.wait_for(w.run(once=True), 5)
    assert db.reclaimed == [2]  # abandoned row recovered; live job 1 never reclaimed
    assert started.count(2) == 2 and started.count(1) == 1
    assert db.jobs[1].attempts == 0 and db.jobs[2].attempts == 1


async def test_the_refill_claim_never_takes_back_an_id_this_bundle_is_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """X2: another slot reclaimed job 1 (back to 'queued') while it runs here; the refill's claim
    excludes live ids, so job 1 is not claimed again (no second run, no release, no warning)."""
    db = FakeJobDB()
    db.add(1, priority=300)
    db.add(2)
    release = asyncio.Event()
    started: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        started.append(job.job_id)
        if job.job_id == 1:
            await release.wait()
            db.jobs[1].status = "succeeded"
            return ok()
        db.jobs[1].status, db.jobs[1].lease_owner = "queued", None  # taken by another slot
        db.jobs[2].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=settings(ingest_bundle_max=2, ingest_heartbeat_s=15))
    with captured() as events:
        run = asyncio.create_task(w.run(once=True))
        await asyncio.sleep(0.3)
        release.set()
        await asyncio.wait_for(run, 3)
    assert started.count(1) == 1
    assert not named(events, "job_claimed_twice")


async def test_generations_are_unique_across_slots(monkeypatch: pytest.MonkeyPatch) -> None:
    """The ``_lost`` key (job id, generation) is worker-wide: two slots' bundles must never hand
    out the same generation."""
    db = FakeJobDB()
    db.add(1, source_system="salesforce", source_system_id=10, priority=300)
    db.add(2, source_system="servicenow", source_system_id=20, priority=200)
    seen: list[int] = []
    real = Worker._run_one

    async def spy(self: Worker, owner: str, job: JobRow, active: Any, stop: Any = None,
                  generation: int = 0, proven: Any = None) -> None:  # fmt: skip
        seen.append(generation)
        await real(self, owner, job, active, stop, generation, proven)

    monkeypatch.setattr(Worker, "_run_one", spy)

    async def fn(job: JobRow) -> RunResult:
        await asyncio.sleep(0.05)
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    await asyncio.wait_for(
        make_worker(db, settings=settings(ingest_bundle_max=1)).run(concurrency=2, once=True), 3
    )
    assert len(seen) == 2 and len(set(seen)) == 2


async def test_the_deferral_table_evicts_entries_not_touched_for_the_horizon() -> None:
    """A job that was deferred once and never again (it ran, or was deleted) must not stay in
    ``_deferrals`` for the life of the process; a job still being deferred keeps its count."""
    db = FakeJobDB()
    for i in (1, 2, 3):
        rec = db.add(i)
        rec.status, rec.lease_owner = "running", "w:0"
    now = [0.0]
    w = make_worker(db, clock=lambda: now[0])
    horizon = DEFER_ALERT_S + w.settings.ingest_retry_max_s
    w._deferrals = {1: _Deferral(1, 0.0, 0.0, 10.0), 2: _Deferral(5, 0.0, horizon - 10, 10.0)}
    now[0] = horizon + 1
    await w._defer("w:0", db.jobs[3].row, "partition busy", _JobOutcome())
    assert set(w._deferrals) == {2, 3}  # 1 evicted (idle past the horizon); 2 still deferring


async def test_repeated_refill_claim_failures_are_logged_once_with_a_traceback() -> None:
    """After a refill claim failure the repeats are WARNING without a traceback until one succeeds."""
    db = FakeJobDB()
    db.always_fail_ops["claim"] = ConnectionError("db down")
    w = make_worker(db)
    state = _RefillState()
    with captured() as events:
        for _ in range(3):
            assert await w._refill("w:0", 1, [], state) == []
        del db.always_fail_ops["claim"]
        assert await w._refill("w:0", 1, [], state) == []  # succeeds (nothing due): resets
        db.always_fail_ops["claim"] = ConnectionError("db down")
        assert await w._refill("w:0", 1, [], state) == []
    failed = named(events, "claim_failed")
    assert [e["log_level"] for e in failed] == ["error", "warning", "warning", "error"]
    assert [("exc_info" in e) for e in failed] == [True, False, False, True]


async def test_a_refill_that_keeps_failing_is_an_error_again_every_alert_interval() -> None:
    """Repeats are WARNING (no traceback) with ``failing_for_s``, but once REFILL_ALERT_S have passed
    since the last ERROR the event is an ERROR again (with a traceback); a success resets it all."""
    db = FakeJobDB()
    db.always_fail_ops["claim"] = ConnectionError("db down")
    now = [1000.0]
    w = make_worker(db, clock=lambda: now[0])
    state = _RefillState()
    alert = worker_mod.REFILL_ALERT_S
    steps = [0.0, 100.0, alert - 1, alert, alert + 100, 2 * alert - 1, 2 * alert]
    with captured() as events:
        for t in steps:
            now[0] = 1000.0 + t
            assert await w._refill("w:0", 1, [], state) == []
        del db.always_fail_ops["claim"]
        assert await w._refill("w:0", 1, [], state) == []  # succeeds: resets
        db.always_fail_ops["claim"] = ConnectionError("db down")
        now[0] += 1
        assert await w._refill("w:0", 1, [], state) == []
    failed = named(events, "claim_failed")
    assert [e["log_level"] for e in failed] == (
        ["error", "warning", "warning", "error", "warning", "warning", "error", "error"]
    )
    assert [("exc_info" in e) for e in failed] == (
        [True, False, False, True, False, False, True, True]
    )
    assert [e.get("repeat") for e in failed] == [None] + [True] * 6 + [None]
    assert [e.get("failing_for_s") for e in failed] == (
        [None, 100, alert - 1, alert, alert + 100, 2 * alert - 1, 2 * alert, None]
    )


async def test_a_run_unwinding_as_lost_does_not_taint_the_next_claim_of_the_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """W1(d): generation 1 was cancelled as lost but is still unwinding when generation 2 of the
    same id runs; a later shutdown cancel of generation 2 is a plain cancel, not a lost lease."""
    db = FakeJobDB()
    db.add(1)
    unwind = asyncio.Event()
    gen2_started = asyncio.Event()
    calls = [0]

    async def fn(job: JobRow) -> RunResult:
        calls[0] += 1
        if calls[0] == 1:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                await unwind.wait()  # slow to unwind
                raise
        gen2_started.set()
        await asyncio.sleep(30)
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db)
    job = replace(db.jobs[1].row, lease_owner="w:0")
    active = {1: 1}
    tasks: dict[int, asyncio.Task[None]] = {}
    with captured() as events:
        t1 = asyncio.create_task(w._run_one("w:0", job, active, None, 1))
        tasks[1] = t1
        await asyncio.sleep(0.01)
        w._cancel_lost(tasks, 1, 1)  # type: ignore[call-arg]
        await asyncio.sleep(0.01)  # t1 is unwinding, not yet done
        active[1] = 2  # the id is claimed again
        t2 = asyncio.create_task(w._run_one("w:0", job, active, None, 2))
        await gen2_started.wait()
        t2.cancel()  # a shutdown cancel of generation 2
        unwind.set()
        await asyncio.gather(t1, t2, return_exceptions=True)
    results = [e["result"] for e in named(events, "job_completed")]
    assert sorted(results) == ["cancelled", "lost"]
    assert w._lost == set()


async def test_a_claim_error_does_not_kill_the_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)
    db.fail_ops["claim"] = ConnectionError("db blip")
    stop = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        stop.set()
        return ok()

    ran = stub_execute(monkeypatch, fn)
    await asyncio.wait_for(make_worker(db).run(stop=stop), 2)
    assert ran == [1]


async def test_once_mode_surfaces_a_claim_error() -> None:
    db = FakeJobDB()
    db.fail_ops["claim"] = ConnectionError("db down")
    with pytest.raises(ConnectionError):
        await make_worker(db).run(once=True)


# ---- pool sizing ----------------------------------------------------------------------------


def test_pool_must_cover_bundles_and_heartbeats() -> None:
    # concurrency 2 x (bundle 5 + 1) + 1 = 13 connections
    w = make_worker(FakeJobDB(), settings=settings(db_pool_size=8, db_max_overflow=5))
    w.check_pool_size(2)  # 13 available: fine
    w = make_worker(FakeJobDB(), settings=settings(db_pool_size=8, db_max_overflow=4))
    with pytest.raises(ValueError, match=r"pool too small.*13"):
        w.check_pool_size(2)


async def test_run_fails_fast_when_the_pool_is_too_small() -> None:
    db = FakeJobDB()
    w = make_worker(db, settings=settings(db_pool_size=5, db_max_overflow=0))
    with pytest.raises(ValueError, match="pool too small"):
        await w.run(2, once=True)
    assert db.claims == []  # nothing was claimed


# ---- logging: one job_completed per job, per-job context, failures never silent --------------


def captured() -> Any:
    """Captured events with the structlog contextvars merged in (as the real processor chain does)."""
    return capture_logs(processors=[structlog.contextvars.merge_contextvars])


def named(events: list[dict[str, Any]], name: str) -> list[dict[str, Any]]:
    return [e for e in events if e["event"] == name]


def completed(events: list[dict[str, Any]], job_id: int = 1) -> dict[str, Any]:
    """The job's single ``job_completed`` event (asserts there is exactly one)."""
    found = [e for e in named(events, "job_completed") if e["job_id"] == job_id]
    assert len(found) == 1, found
    return found[0]


@pytest.mark.parametrize(
    ("result_kw", "max_attempts", "outcome", "level", "error_code"),
    [
        ({}, 5, "succeeded", "info", None),
        ({"status": "failed", "error": "RuntimeError: x"}, 5, "retry", "warning", "run_failed"),
        ({"status": "failed", "error": "RuntimeError: x"}, 1, "failed", "error", "run_failed"),
        (
            {"status": "failed", "error": "bad", "retryable": False},
            5, "failed", "error", "run_failed",
        ),
        ({"status": "paused"}, 5, "paused", "info", None),
        ({"status": "cancelled"}, 5, "cancelled", "info", None),
        ({"status": "lost"}, 5, "lost", "warning", None),
    ],
)  # fmt: skip
async def test_job_completed_is_emitted_once_with_the_outcome(
    monkeypatch: pytest.MonkeyPatch,
    result_kw: dict[str, Any],
    max_attempts: int,
    outcome: str,
    level: str,
    error_code: str | None,
) -> None:
    db = FakeJobDB()
    db.add(1, max_attempts=max_attempts)
    kw = dict(result_kw)
    status = kw.pop("status", "succeeded")

    async def fn(job: JobRow) -> RunResult:
        return ok(status, load_batch_id=77, **kw)

    stub_execute(monkeypatch, fn)
    with captured() as events:
        await make_worker(db).run(once=True)
    done = completed(events)
    assert (done["result"], done["log_level"], done["error_code"]) == (outcome, level, error_code)
    shared = {"succeeded": "success", "paused": "cancelled", "cancelled": "cancelled",
              "released": "cancelled"}  # fmt: skip
    assert done["outcome"] == shared.get(outcome, "failure")  # the logging standard's shared enum
    assert done["load_batch_id"] == 77 and done["duration_ms"] >= 0
    assert (done["kind"], done["source_system"], done["worker"], done["attempt"]) == (
        "manual", "salesforce", "w", 1,
    )  # fmt: skip


async def test_failed_attempts_are_logged_as_job_retry_then_job_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1, max_attempts=2)

    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="RuntimeError: boom")

    stub_execute(monkeypatch, fn)
    w = make_worker(db)
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
        db.jobs[1].not_before = None
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    (retry,) = named(events, "job_retry")
    assert retry["attempt"] == 1 and retry["max_attempts"] == 2 and 5 <= retry["delay_s"] <= 10.5
    (failed,) = named(events, "job_failed")
    assert (failed["attempt"], failed["error_code"], failed["outcome"]) == (
        2,
        "run_failed",
        "failure",
    )
    assert [e["result"] for e in named(events, "job_completed")] == ["retry", "failed"]


@pytest.mark.parametrize(
    ("exc", "code"),
    [
        (UnknownLoaderError("no loader registered for sf/x"), "unknown_loader"),
        (FeedNotRegisteredError("no landing.feed row"), "feed_not_registered"),
    ],
)
async def test_an_unregistered_job_logs_job_failed(
    monkeypatch: pytest.MonkeyPatch, exc: Exception, code: str
) -> None:
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        raise exc

    stub_execute(monkeypatch, fn)
    with captured() as events:
        await make_worker(db).run(once=True)
    (failed,) = named(events, "job_failed")
    assert failed["log_level"] == "warning" and failed["job_id"] == 1
    assert (failed["error_code"], failed["outcome"]) == (code, "failure")
    done = completed(events)
    assert (done["result"], done["error_code"]) == ("failed", code)


async def test_a_released_job_says_why(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)
    db.add(2)

    async def fn(job: JobRow) -> RunResult:
        db.unclaimable.add(job.job_id)
        raise FeedDisabledError("feed is off")

    stub_execute(monkeypatch, fn)
    with captured() as events:
        await make_worker(db).run(once=True)
    assert {e["reason"] for e in named(events, "job_released")} == {"feed_disabled"}
    assert {e["result"] for e in named(events, "job_completed")} == {"released"}

    db = FakeJobDB()
    db.add(1)
    w = make_worker(db)
    stop = asyncio.Event()
    stop.set()
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"), stop)
    assert [e["reason"] for e in named(events, "job_released")] == ["shutdown"]
    assert completed(events)["result"] == "released"


async def test_a_crash_in_one_job_is_logged_with_error_fields_and_completed_as_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        raise RuntimeError("loader blew up outside the runner")

    stub_execute(monkeypatch, fn)
    with captured() as events:
        await make_worker(db).run(once=True)
    (crash,) = named(events, "job_crashed")
    assert crash["log_level"] == "error" and crash["error_code"] == "job_crashed"
    assert crash["error_type"] == "RuntimeError" and isinstance(crash["exc_info"], RuntimeError)
    assert completed(events)["result"] == "failed"


async def test_shutdown_cancellation_is_cancelled_at_info_not_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    stop = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        stop.set()
        await asyncio.sleep(30)
        return ok()

    stub_execute(monkeypatch, fn)
    with captured() as events:
        await asyncio.wait_for(make_worker(db).run(stop=stop), 2)
    done = completed(events)
    assert (done["result"], done["log_level"]) == ("cancelled", "info")
    assert not [e for e in events if e["log_level"] in ("error", "critical")]


async def test_a_job_cancelled_for_a_lost_lease_is_lost(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)
    started = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        started.set()
        await asyncio.sleep(30)
        return ok()

    stub_execute(monkeypatch, fn)
    with captured() as events:
        run = asyncio.create_task(make_worker(db).run(once=True))
        await started.wait()
        await asyncio.sleep(0.005)
        db.steal(1)
        await asyncio.wait_for(run, 2)
    done = completed(events)
    assert (done["result"], done["log_level"]) == ("lost", "warning")
    assert named(events, "lease_not_renewed")[0]["error_code"] == "lease_not_renewed"


async def test_a_hung_heartbeat_is_a_failed_one_and_the_suspended_refill_is_logged_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A renewal that never returns is bounded (one heartbeat interval) and handled as a failure;
    the refill skipped for lack of lease proof is logged once for the episode."""
    from tests.unit.fakes_orchestration import FakeJobStore

    async def hang(self: Any, owner: str, job_ids: Any, lease_s: float) -> set[int]:
        await asyncio.sleep(30)
        return set()

    monkeypatch.setattr(FakeJobStore, "heartbeat", hang)
    db = FakeJobDB()
    for i in (1, 2):
        db.add(i, priority=400 - i)

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 1:
            await asyncio.sleep(0.4)  # outlives several heartbeat intervals
        else:
            await asyncio.sleep(0.1)
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=settings(ingest_bundle_max=2))
    with captured() as events:
        await asyncio.wait_for(w.run(once=True), 5)
    assert named(events, "heartbeat_failed")  # the hung renewal was cut off and logged
    assert len(named(events, "refill_suspended")) == 1  # once per episode, not per poll tick
    assert not named(events, "bundle_refilled")


async def test_a_lost_job_is_not_heartbeated_again_while_it_unwinds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    started = asyncio.Event()
    unwound = False

    async def fn(job: JobRow) -> RunResult:
        nonlocal unwound
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(0.15)  # closing its batch: a second cancel would cut this short
            unwound = True
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    with captured() as events:
        run = asyncio.create_task(make_worker(db).run(once=True))
        await started.wait()
        await asyncio.sleep(0.005)
        db.steal(1)
        await asyncio.wait_for(run, 3)
    assert unwound
    assert len(named(events, "lease_not_renewed")) == 1  # fenced once, not re-cancelled each beat
    assert len([h for h in db.heartbeats if 1 in h[1]]) <= 2  # the beat that found it lost, at most


@pytest.mark.parametrize(
    ("active", "db_down", "healthy", "round_trips"),
    [({1: 7}, True, False, 0), ({1: 7}, False, True, 1), ({}, False, True, 0)],
)
async def test_a_beat_with_only_lost_jobs_is_not_proof_of_health(
    active: dict[int, int], db_down: bool, healthy: bool, round_trips: int
) -> None:
    """Every job fenced: the beat is a real (empty) round trip, so ``last_ok`` moves only when the
    database answered; a failing one is logged as ``heartbeat_failed``. An empty bundle is healthy."""
    from cem.ingestion.worker import _BeatHealth

    db = FakeJobDB()
    if db_down:
        db.always_fail_ops["heartbeat"] = ConnectionError("db down")
    w = make_worker(db)
    w._lost.add((1, 7))
    health = _BeatHealth(-1.0)
    with captured() as events:
        beat = asyncio.create_task(w._heartbeat("o", active, {}, health))
        await asyncio.sleep(0.2)
        beat.cancel()
        await asyncio.gather(beat, return_exceptions=True)
    assert (health.last_ok != -1.0) is healthy
    assert bool(named(events, "heartbeat_failed")) is db_down
    assert (len(db.heartbeats) > 0) is bool(round_trips)
    assert all(h[1] == [] for h in db.heartbeats)  # nothing renewed: the lost job is left out


async def test_a_lost_job_whose_close_hangs_is_cancelled_again_after_one_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first cancel is swallowed by a hung close; a lease later the heartbeat cancels it again,
    the bundle ends and the next due job runs. A close shorter than a lease is never interrupted
    (``test_a_lost_job_is_not_heartbeated_again_while_it_unwinds``)."""
    db = FakeJobDB()
    db.add(1, priority=500)
    db.add(2, priority=100)
    started = asyncio.Event()
    first_cancel = asyncio.Event()
    ran: list[int] = []
    now = [0.0]

    async def fn(job: JobRow) -> RunResult:
        ran.append(job.job_id)
        if job.job_id == 2:
            db.jobs[2].status = "succeeded"
            return ok()
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            first_cancel.set()
            await asyncio.sleep(30)  # the close hangs: only a second cancel ends it
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(
        db, clock=lambda: now[0], settings=settings(ingest_bundle_max=1, ingest_lease_s=5)
    )
    with captured() as events:
        run = asyncio.create_task(w.run(once=True))
        await started.wait()
        await asyncio.sleep(0.005)
        db.steal(1)
        await asyncio.wait_for(first_cancel.wait(), 2)
        await asyncio.sleep(0.1)  # many beats, less than a lease: not cancelled again
        assert not run.done() and not named(events, "lost_job_recancelled")
        now[0] = 6.0  # one lease after it was fenced
        await asyncio.wait_for(run, 3)
    (again,) = named(events, "lost_job_recancelled")
    assert again["job_id"] == 1
    assert ran == [1, 2]  # the second due job ran once the bundle's place was free


async def test_job_context_is_isolated_between_concurrent_jobs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    for i in (1, 2, 3):
        db.add(i)
    seen: dict[int, list[Any]] = {}
    gate = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        before = structlog.contextvars.get_contextvars()["job_id"]
        if len(seen) == 2:
            gate.set()  # every job has bound its context before any of them continues
        seen[job.job_id] = [before]
        await gate.wait()
        await asyncio.sleep(0)
        seen[job.job_id].append(structlog.contextvars.get_contextvars()["job_id"])
        structlog.get_logger("t").info("inside_job")
        return ok()

    stub_execute(monkeypatch, fn)
    with captured() as events:
        await make_worker(db).run(once=True)
        assert "job_id" not in structlog.contextvars.get_contextvars()  # nothing leaks out
    assert seen == {1: [1, 1], 2: [2, 2], 3: [3, 3]}
    assert sorted((e["job_id"], e["worker"], e["attempt"]) for e in named(events, "inside_job")) == [
        (1, "w", 1), (2, "w", 1), (3, "w", 1),
    ]  # fmt: skip


async def test_worker_started_and_stopped_are_logged(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    with captured() as events:
        await make_worker(db).run(2, once=True)
    (started,) = named(events, "worker_started")
    assert (started["worker"], started["concurrency"], started["once"]) == ("w", 2, True)
    (stopped,) = named(events, "worker_stopped")
    assert (stopped["worker"], stopped["reason"]) == ("w", "drained") and stopped[
        "duration_ms"
    ] >= 0
    assert events.index(started) < events.index(stopped)


async def test_a_claim_failure_is_logged_with_error_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.fail_ops["claim"] = ConnectionError("db down")
    with captured() as events, pytest.raises(ConnectionError):
        await make_worker(db).run(once=True)
    (failed,) = named(events, "claim_failed")
    assert failed["error_code"] == "claim_failed" and failed["error_type"] == "ConnectionError"
    assert isinstance(failed["exc_info"], ConnectionError)
    assert named(events, "worker_stopped")[0]["reason"] == "error"


# ---- shutdown: a job whose close hangs cannot hold the process --------------------------------


def lease_settings(**kw: Any) -> Settings:
    """A lease of 0.3 s (below the validated minimum) so "one lease later" is a real sleep."""
    return settings(**kw).model_copy(update={"ingest_lease_s": 0.3})


def swallowing(db: FakeJobDB, monkeypatch: pytest.MonkeyPatch, cancels_to_swallow: int = 1) -> Any:
    """Jobs whose close hangs: the first ``cancels_to_swallow`` cancels are swallowed (the job goes
    back to sleep), the next one ends it. Returns ``(started, cancelled)``: ``cancelled[n]`` is set
    by the n-th cancel (from 0)."""
    started = asyncio.Event()
    cancelled = [asyncio.Event() for _ in range(cancels_to_swallow + 1)]
    cancels = [0]

    async def fn(job: JobRow) -> RunResult:
        started.set()
        while True:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancelled[cancels[0]].set()
                cancels[0] += 1
                if cancels[0] > cancels_to_swallow:
                    raise

    stub_execute(monkeypatch, fn)
    return started, cancelled


@pytest.mark.parametrize("once", [False, True])
async def test_a_shutdown_whose_job_close_hangs_is_cancelled_again_after_one_lease(
    monkeypatch: pytest.MonkeyPatch, once: bool
) -> None:
    db = FakeJobDB()
    db.add(1)
    started, _ = swallowing(db, monkeypatch)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    stop = asyncio.Event()
    with captured() as events:
        run = asyncio.create_task(w.run(once=once, stop=stop))
        await started.wait()
        stop.set()
        await asyncio.wait_for(run, 3)  # before: never ends
    (again,) = named(events, "shutdown_job_recancelled")
    assert (again["job_id"], again["lease_owner"], again["worker"]) == (1, "w:0", "w")
    assert again["log_level"] == "warning"
    assert (db.status(1), db.jobs[1].attempts) == ("queued", 0)  # released, no attempt


async def test_a_close_shorter_than_a_lease_is_not_interrupted_by_the_shutdown_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    started, closed = asyncio.Event(), asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(0.1)  # less than the 0.3 s lease
            closed.set()
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    stop = asyncio.Event()
    with captured() as events:
        run = asyncio.create_task(w.run(stop=stop))
        await started.wait()
        stop.set()
        await asyncio.wait_for(run, 3)
    assert closed.is_set() and not named(events, "shutdown_job_recancelled")
    assert (db.status(1), db.jobs[1].attempts) == ("queued", 0)


async def test_the_shutdown_guard_leaves_a_lost_job_to_the_heartbeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A job fenced as lost is re-cancelled by the heartbeat on its own clock, not by the guard:
    neither its grace pass nor its re-cancels touch it."""
    db = FakeJobDB()
    db.add(1)
    started, cancelled = swallowing(db, monkeypatch, cancels_to_swallow=1)
    now = [0.0]
    w = make_worker(db, clock=lambda: now[0], settings=lease_settings(ingest_bundle_max=1))
    stop = asyncio.Event()
    with captured() as events:
        run = asyncio.create_task(w.run(stop=stop))
        await started.wait()
        await asyncio.sleep(0.005)
        db.steal(1)
        await asyncio.wait_for(cancelled[0].wait(), 2)  # the heartbeat fenced it (swallowed)
        stop.set()
        await asyncio.sleep(
            0.6
        )  # past the grace and a guard lease: it looked and left the lost job
        assert not cancelled[1].is_set()
        assert not run.done() and not named(events, "shutdown_job_recancelled")
        now[0] = 6.0  # one lease after the fence: the heartbeat cancels it again
        await asyncio.wait_for(run, 3)
    assert cancelled[1].is_set()
    assert len(named(events, "lost_job_recancelled")) == 1
    assert not named(events, "shutdown_job_recancelled")


async def test_a_bundle_cancelled_from_outside_leaves_a_lost_job_to_the_heartbeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """While the heartbeat is alive, the bundle's own wind-down does not re-cancel a lost job."""
    db = FakeJobDB()
    db.add(1)
    started, cancelled = swallowing(db, monkeypatch, cancels_to_swallow=1)
    now = [0.0]
    w = make_worker(db, clock=lambda: now[0], settings=lease_settings(ingest_bundle_max=1))
    with captured() as events:
        bundle = asyncio.create_task(w.run_bundle("w:0", await w.claim_bundle("w:0")))
        await started.wait()
        await asyncio.sleep(0.005)
        db.steal(1)
        await asyncio.wait_for(cancelled[0].wait(), 2)  # fenced by the heartbeat (swallowed)
        bundle.cancel()
        await asyncio.sleep(0.7)  # two wind-down leases: neither touches the lost job
        assert not cancelled[1].is_set() and not bundle.done()
        now[0] = 6.0
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(bundle, 3)
    assert cancelled[1].is_set() and not named(events, "shutdown_job_recancelled")


async def test_a_bundle_cancelled_from_outside_ends_even_if_a_job_swallows_the_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    started, _ = swallowing(db, monkeypatch)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    with captured() as events:
        bundle = asyncio.create_task(w.run_bundle("w:0", await w.claim_bundle("w:0")))
        await started.wait()
        bundle.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(bundle, 3)  # before: the gather never ends
    assert len(named(events, "shutdown_job_recancelled")) == 1
    assert (db.status(1), db.jobs[1].attempts) == ("queued", 0)


# ---- a gated page commit that renewed the lease is proof of it --------------------------------


async def test_units_that_keep_renewing_the_lease_are_not_fenced_while_heartbeats_fail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Heartbeats always fail; a job whose units commit renewals (the ``LEASE_RENEWED`` observer)
    keeps its proof and runs on past a lease; once it stops renewing it is fenced a lease later."""
    db = FakeJobDB()
    db.add(1)
    db.always_fail_ops["heartbeat"] = ConnectionError("db down")
    started = asyncio.Event()
    observer: list[Any] = []

    fenced = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        observer.append(LEASE_RENEWED.get())
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            fenced.set()
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    now = [0.0]
    w = make_worker(db, clock=lambda: now[0], settings=lease_settings(ingest_bundle_max=1))
    with captured() as events:
        stop = asyncio.Event()
        run = asyncio.create_task(w.run(stop=stop))
        await started.wait()
        for t in (0.2, 0.4, 0.6, 0.8, 1.0):  # each unit renews; far more than a lease in total
            now[0] = t
            observer[0](0.0)
            await asyncio.sleep(0.05)  # several failing beats
            assert not run.done() and not named(events, "lease_expired_unrenewed")
        now[0] = 1.2  # 0.2 s after the last proof: less than a lease
        await asyncio.sleep(0.05)
        assert not run.done()
        now[0] = 1.35  # a lease after the last proof
        await asyncio.wait_for(fenced.wait(), 3)
        stop.set()
        await asyncio.wait_for(run, 3)
    assert len(named(events, "lease_expired_unrenewed")) == 1
    assert named(events, "job_completed")[0]["result"] == "lost"


async def test_a_lease_renewal_from_a_stale_generation_is_no_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    started, release = asyncio.Event(), asyncio.Event()
    observer: list[Any] = []

    async def fn(job: JobRow) -> RunResult:
        observer.append(LEASE_RENEWED.get())
        started.set()
        await release.wait()
        return ok()

    stub_execute(monkeypatch, fn)
    now = [10.0]
    w = make_worker(db, clock=lambda: now[0])
    job = replace(db.jobs[1].row, lease_owner="w:0")
    active, proven = {1: 1}, {1: 5.0}
    task = asyncio.create_task(w._run_one("w:0", job, active, None, 1, proven))
    await started.wait()
    observer[0](1.0)
    assert proven == {1: 9.0}  # now - age
    observer[0](8.0)
    assert proven == {1: 9.0}  # never moved back
    active[1] = 2  # the id was claimed again: the run in flight is a previous generation
    now[0] = 20.0
    observer[0](0.0)
    assert proven == {1: 9.0}
    release.set()
    await task
    assert LEASE_RENEWED.get() is None  # the job's task leaves nothing behind


# ---- a failed deferral is tried once more -----------------------------------------------------


def _deferring(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="busy", deferred=True)

    stub_execute(monkeypatch, fn)


async def test_a_deferral_whose_acknowledgement_is_lost_is_not_a_crash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first defer commits but raises (a lost acknowledgement): the retry matches nothing (the
    row is no longer ours / running), the job is deferred once, costs no attempt and is not crashed."""
    from tests.unit.fakes_orchestration import FakeJobStore

    db = FakeJobDB()
    db.add(1)
    _deferring(monkeypatch)
    real = FakeJobStore.defer
    calls = [0]

    async def defer_then_lose_the_ack(
        self: Any, job_id: int, owner: str, delay_s: float, error: str | None
    ) -> None:
        calls[0] += 1
        await real(self, job_id, owner, delay_s, error)
        if calls[0] == 1:
            raise ConnectionError("lost acknowledgement")

    monkeypatch.setattr(FakeJobStore, "defer", defer_then_lose_the_ack)
    w = make_worker(db)
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    assert calls[0] == 2
    r = db.jobs[1]
    assert (r.status, r.attempts, r.last_error) == ("queued", 0, "busy")
    assert db.refused == [("defer", 1)]  # the retry matched nothing
    (retried,) = named(events, "job_defer_retried")
    assert retried["log_level"] == "warning" and retried["error_code"] == "job_defer_retried"
    assert "exc_info" not in retried
    assert not named(events, "job_crashed")
    assert completed(events)["result"] == "deferred"
    assert w._deferrals[1].count == 1  # counted once


async def test_a_deferral_that_failed_before_applying_succeeds_on_the_second_try(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    _deferring(monkeypatch)
    db.fail_ops["defer"] = ConnectionError("db blip")  # raised once, before anything is applied
    w = make_worker(db)
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    r = db.jobs[1]
    assert (r.status, r.attempts, r.last_error) == ("queued", 0, "busy")
    assert len(named(events, "job_defer_retried")) == 1 and not named(events, "job_crashed")
    assert completed(events)["result"] == "deferred"


async def test_a_deferral_that_fails_twice_is_a_crash_as_before(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    _deferring(monkeypatch)
    db.always_fail_ops["defer"] = ConnectionError("db down")
    w = make_worker(db)
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    assert len(named(events, "job_defer_retried")) == 1
    (crash,) = named(events, "job_crashed")
    assert crash["error_code"] == "job_crashed"
    assert completed(events)["result"] == "failed"
    assert db.jobs[1].status == "running"  # left to the lease expiry, as for any crash


# ---- the proof map ----------------------------------------------------------------------------


def _capture_proven(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Wrap ``Worker._heartbeat``: ``seen['proven']`` is the bundle's proof map, ``seen['initial']``
    a copy of it when the heartbeat started."""
    seen: dict[str, Any] = {}
    real = Worker._heartbeat

    async def hb(self: Worker, owner: str, active: Any, tasks: Any, health: Any = None,
                 proven: Any = None) -> None:  # fmt: skip
        seen["proven"], seen["initial"] = proven, dict(proven)
        await real(self, owner, active, tasks, health, proven)

    monkeypatch.setattr(Worker, "_heartbeat", hb)
    return seen


async def test_a_long_bundle_keeps_proof_times_only_for_live_jobs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    for i in range(1, 9):
        db.add(i)
    seen = _capture_proven(monkeypatch)
    sizes: list[int] = []

    async def fn(job: JobRow) -> RunResult:
        sizes.append(len(seen["proven"]))  # includes this job
        await asyncio.sleep(0.01)
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    ran = stub_execute(monkeypatch, fn)
    await asyncio.wait_for(
        make_worker(db, settings=settings(ingest_bundle_max=2)).run(once=True), 5
    )
    assert sorted(ran) == list(range(1, 9))  # many refills
    assert max(sizes) <= 2  # never a finished job's entry
    assert seen["proven"] == {}


async def test_a_slow_claim_does_not_postpone_the_first_proof_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The leases start at the claim: the proof time is the clock before it, not after."""
    db = FakeJobDB()
    db.add(1)
    seen = _capture_proven(monkeypatch)
    now = [100.0]
    real_claim = Worker.claim_bundle

    async def slow_claim(self: Worker, owner: str) -> list[JobRow]:
        got = await real_claim(self, owner)
        now[0] += 50.0  # the claim took 50 s
        return got

    monkeypatch.setattr(Worker, "claim_bundle", slow_claim)

    async def fn(job: JobRow) -> RunResult:
        return ok()

    stub_execute(monkeypatch, fn)
    await make_worker(db, clock=lambda: now[0]).run(once=True)
    assert seen["initial"] == {1: 100.0}


# ---- claims are bounded -----------------------------------------------------------------------


def _hanging(monkeypatch: pytest.MonkeyPatch, op: str, hang_calls: Any) -> asyncio.Event:
    """Make ``FakeJobStore.<op>`` hang (forever) on the calls ``hang_calls(n)`` says (n from 1);
    the returned event is set when a call starts hanging."""
    from tests.unit import fakes_orchestration

    real = getattr(fakes_orchestration.FakeJobStore, op)
    calls = [0]
    hung = asyncio.Event()

    async def maybe_hang(self: Any, *a: Any, **kw: Any) -> Any:
        calls[0] += 1
        if hang_calls(calls[0]):
            hung.set()
            await asyncio.sleep(30)
        return await real(self, *a, **kw)

    monkeypatch.setattr(fakes_orchestration.FakeJobStore, op, maybe_hang)
    return hung


async def test_a_hung_slot_claim_is_a_failed_claim_and_the_slot_goes_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    _hanging(monkeypatch, "claim", lambda n: n == 1)
    stop = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        stop.set()
        return ok()

    ran = stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=lease_settings())
    with captured() as events:
        await asyncio.wait_for(w.run(stop=stop), 3)  # before: the first claim never returns
    assert ran == [1]  # the next claim ran it
    (failed,) = named(events, "claim_failed")
    assert failed["error_type"] == "TimeoutError" and "refill" not in failed


async def test_a_hung_refill_claim_does_not_stall_the_bundle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    _hanging(monkeypatch, "claim", lambda n: n in (2, 3))  # the first two refills hang

    async def fn(job: JobRow) -> RunResult:
        await asyncio.sleep(0.5)
        db.jobs[1].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=2))
    with captured() as events:
        await asyncio.wait_for(w.run(once=True), 5)
    refills = [e for e in named(events, "claim_failed") if e.get("refill")]
    assert refills and refills[0]["error_type"] == "TimeoutError"


async def test_stop_during_a_hung_refill_ends_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    db = FakeJobDB()
    db.add(1)
    hung = _hanging(monkeypatch, "claim", lambda n: n >= 2)
    started = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        started.set()
        await asyncio.sleep(30)  # only the shutdown cancel ends it
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=2))
    stop = asyncio.Event()
    run = asyncio.create_task(w.run(stop=stop))
    await started.wait()
    await asyncio.wait_for(hung.wait(), 2)  # the refill is hanging in its claim
    stop.set()
    await asyncio.wait_for(run, 3)  # before: never ends


async def test_a_hung_release_of_a_duplicate_claim_is_a_failed_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    _hanging(monkeypatch, "release", lambda n: True)
    w = make_worker(db, settings=lease_settings())
    with captured() as events:
        await asyncio.wait_for(w._release_duplicate("w:0", db.jobs[1].row), 3)
    (failed,) = named(events, "job_release_failed")
    assert failed["reason"] == "claimed_twice" and failed["error_type"] == "TimeoutError"


# ---- a release after a cancel is never abandoned ------------------------------------------------


def _slow(monkeypatch: pytest.MonkeyPatch, op: str, seconds: float, then: Any = None) -> None:
    """Make ``FakeJobStore.<op>`` take ``seconds`` first, then run for real (or call ``then()``)."""
    from tests.unit import fakes_orchestration

    real = getattr(fakes_orchestration.FakeJobStore, op)

    async def slow(self: Any, *a: Any, **kw: Any) -> Any:
        await asyncio.sleep(seconds)
        if then is not None:
            return then()
        return await real(self, *a, **kw)

    monkeypatch.setattr(fakes_orchestration.FakeJobStore, op, slow)


def _other_tasks() -> list[asyncio.Task[Any]]:
    return [t for t in asyncio.all_tasks() if t is not asyncio.current_task() and not t.done()]


async def test_a_shutdown_recancel_landing_on_a_release_does_not_abandon_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Close 0.25 s and release 0.1 s, each below a lease (0.3 s; the release is bounded to half of
    it): the guard's re-cancel (grace + one lease) lands while the release runs. The release still
    ends, the job is queued, and nothing is left running when ``run`` returns."""
    db = FakeJobDB()
    db.add(1)
    started = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(0.25)
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    _slow(monkeypatch, "release_after_cancel", 0.1)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    stop = asyncio.Event()
    with captured() as events:
        run = asyncio.create_task(w.run(stop=stop))
        await started.wait()
        stop.set()
        await asyncio.wait_for(run, 3)
    assert (db.status(1), db.jobs[1].attempts, db.jobs[1].lease_owner) == ("queued", 0, None)
    assert [e["reason"] for e in named(events, "job_released")] == ["shutdown_cancelled"]
    assert not named(events, "job_release_failed")
    assert _other_tasks() == []


async def test_a_hung_close_and_a_hung_release_still_end_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The release is bounded to half a lease: a hung one is one ``job_release_failed``, the run
    ends and no task is left holding a connection."""
    db = FakeJobDB()
    db.add(1)
    started, _ = swallowing(db, monkeypatch)  # the close hangs: the second cancel ends it
    _hanging(monkeypatch, "release_after_cancel", lambda n: True)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    stop = asyncio.Event()
    with captured() as events:
        run = asyncio.create_task(w.run(stop=stop))
        await started.wait()
        stop.set()
        await asyncio.wait_for(run, 3)  # before: the release is unbounded
    (failed,) = named(events, "job_release_failed")
    assert failed["reason"] == "shutdown_cancelled" and failed["error_type"] == "TimeoutError"
    assert _other_tasks() == []


async def test_a_recancel_during_a_failing_release_logs_it_and_leaks_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A second cancel lands on the release, which then fails: the failure is logged as
    ``job_release_failed`` and asyncio never reports an unretrieved exception (its default handler
    would print the raw error text)."""
    import gc

    db = FakeJobDB()
    db.add(1)

    def boom() -> None:
        raise RuntimeError("canary-secret")

    _slow(monkeypatch, "release_after_cancel", 0.1, then=boom)
    w = make_worker(db, settings=lease_settings())
    handled: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda loop, ctx: handled.append(ctx))
    try:
        with captured() as events:
            release = asyncio.create_task(w._release_after_cancel("w:0", db.jobs[1].row))
            await asyncio.sleep(0.03)
            release.cancel()  # the re-cancel, mid-release
            await asyncio.wait_for(release, 3)  # the release is awaited to its end
            gc.collect()
            await asyncio.sleep(0)
    finally:
        asyncio.get_running_loop().set_exception_handler(None)
    (failed,) = named(events, "job_release_failed")
    assert failed["error_type"] == "RuntimeError" and failed["reason"] == "shutdown_cancelled"
    assert handled == []


async def test_a_release_that_swallows_its_timeouts_cancel_is_cancelled_again_past_its_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The release is bounded to half a lease; one that swallows that cancel is cancelled again
    each lease (a cancel of the waiter alone is forwarded to nothing)."""
    from tests.unit import fakes_orchestration

    db = FakeJobDB()
    db.add(1)
    cancels = [0]

    async def stubborn(self: Any, *a: Any, **kw: Any) -> None:
        while True:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancels[0] += 1
                if cancels[0] >= 2:
                    raise

    monkeypatch.setattr(fakes_orchestration.FakeJobStore, "release_after_cancel", stubborn)
    w = make_worker(db, settings=lease_settings())
    with captured() as events:
        await asyncio.wait_for(w._release_after_cancel("w:0", db.jobs[1].row), 3)  # before: never
    assert cancels[0] == 2
    (failed,) = named(events, "job_release_failed")  # the teardown is logged
    assert failed["reason"] == "shutdown_cancelled"
    assert _other_tasks() == []


class _TrackPool:
    """Records the state of the world when the pool is closed."""

    def __init__(self, db: FakeJobDB, ended: asyncio.Event | None = None) -> None:
        self.db = db
        self.closed_with: tuple[str, bool] | None = None
        self.ended = ended

    def session_for(self, loader_cls: type) -> None:
        return None

    async def aclose(self) -> None:
        self.closed_with = (self.db.status(1), self.ended is not None and self.ended.is_set())


def _slot_worker(db: FakeJobDB, pool: Any, **kw: Any) -> Worker:
    return Worker(
        None, lease_settings(ingest_bundle_max=1, **kw), pool, None, worker_id="w", jobs=db.tx
    )  # type: ignore[arg-type]


async def test_an_outer_cancel_waits_for_every_slot_before_the_pool_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two slots, one running a job with a 0.2 s close, the other idle: the idle slot's cancel must
    not end ``run`` (and close the pool) while the job is still closing."""
    db = FakeJobDB()
    db.add(1)
    started, ended = asyncio.Event(), asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(0.2)  # the close
            raise
        finally:
            ended.set()
        return ok()

    stub_execute(monkeypatch, fn)
    pool = _TrackPool(db, ended)
    w = _slot_worker(db, pool)
    run = asyncio.create_task(w.run(concurrency=2))
    await started.wait()
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run, 3)
    assert pool.closed_with == ("queued", True)  # before: closed with the job still running
    assert _other_tasks() == []


async def test_once_with_a_failing_slot_stops_the_others_jobs_before_the_pool_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``--once --concurrency 2``: slot 1's claim fails while slot 0's job runs. The job is cancelled
    and handed back (queued, no attempt) before the pool closes; then the claim error is raised."""
    from tests.unit import fakes_orchestration

    db = FakeJobDB()
    db.add(1)
    started, ended = asyncio.Event(), asyncio.Event()
    real_claim = fakes_orchestration.FakeJobStore.claim

    async def claim(self: Any, owner: str, *a: Any, **kw: Any) -> Any:
        if owner == "w:1":
            await started.wait()  # the other slot's job is running
            raise ConnectionError("db down")
        return await real_claim(self, owner, *a, **kw)

    monkeypatch.setattr(fakes_orchestration.FakeJobStore, "claim", claim)

    async def fn(job: JobRow) -> RunResult:
        started.set()
        try:
            await asyncio.sleep(30)
        finally:
            ended.set()
        return ok()

    stub_execute(monkeypatch, fn)
    pool = _TrackPool(db, ended)
    w = _slot_worker(db, pool)
    with captured() as events, pytest.raises(ConnectionError):
        await asyncio.wait_for(w.run(concurrency=2, once=True), 3)
    assert pool.closed_with == ("queued", True)  # before: closed with the job running
    assert (db.status(1), db.jobs[1].attempts) == ("queued", 0)
    assert [e["reason"] for e in named(events, "worker_stopped")] == ["error"]
    assert _other_tasks() == []


async def test_a_slot_that_ends_cancelled_by_itself_ends_the_run_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = make_worker(FakeJobDB())

    async def slot(slot: int, once: bool, stop: asyncio.Event) -> None:
        if slot == 1:
            raise asyncio.CancelledError
        await asyncio.sleep(30)

    monkeypatch.setattr(w, "_slot", slot)
    with captured() as events, pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(w.run(concurrency=2), 3)
    assert [e["reason"] for e in named(events, "worker_stopped")] == ["cancelled"]
    assert _other_tasks() == []


# ---- the bundle's wind-down forwards a second cancel -----------------------------------------


async def test_a_second_cancel_of_the_bundle_reaches_a_job_that_is_closing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    started, second = asyncio.Event(), asyncio.Event()
    ended = [False]

    async def fn(job: JobRow) -> RunResult:
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            try:
                await asyncio.sleep(0.2)  # the close: a second cancel cuts it short
            except asyncio.CancelledError:
                second.set()
                raise
            raise
        finally:
            ended[0] = True
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    bundle = asyncio.create_task(w.run_bundle("w:0", await w.claim_bundle("w:0")))
    await started.wait()
    bundle.cancel()
    await asyncio.sleep(0.02)
    bundle.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(bundle, 3)
    assert second.is_set() and ended[0]  # before: the job outlived the bundle, unfenced
    assert (db.status(1), db.jobs[1].attempts) == ("queued", 0)
    assert _other_tasks() == []


async def test_an_outer_cancel_while_the_heartbeat_unwinds_is_not_swallowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bundle ends normally; a cancel landing while the heartbeat is still unwinding is not
    swallowed, and the heartbeat is not left alive behind it: when the bundle returns nothing is
    left running (it would hold a connection while the pool closes)."""
    db = FakeJobDB()
    db.add(1)
    beat_cancelled = asyncio.Event()
    unwound = [False]
    real = Worker._heartbeat

    async def slow_unwind(self: Worker, *a: Any, **kw: Any) -> None:
        try:
            await real(self, *a, **kw)
        except asyncio.CancelledError:
            beat_cancelled.set()
            try:
                await asyncio.sleep(0.2)  # unwinding takes a while (the outer cancel cuts it)
            finally:
                unwound[0] = True
            raise

    monkeypatch.setattr(Worker, "_heartbeat", slow_unwind)

    async def fn(job: JobRow) -> RunResult:
        db.jobs[1].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=settings(ingest_bundle_max=1))
    bundle = asyncio.create_task(w.run_bundle("w:0", await w.claim_bundle("w:0")))
    await asyncio.wait_for(beat_cancelled.wait(), 2)
    bundle.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(bundle, 3)
    assert unwound[0] and _other_tasks() == []  # before: returned at once, the heartbeat alive


async def test_a_heartbeat_whose_cancel_surfaces_as_an_error_does_not_hang_the_bundle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cancel lands in a renewal and comes out as another exception (a driver failing while it
    drains): the heartbeat must leave, not loop on over an empty bundle for ever."""
    db = FakeJobDB()
    db.add(1)
    entered = asyncio.Event()
    from tests.unit import fakes_orchestration

    async def heartbeat(self: Any, *a: Any, **kw: Any) -> set[int]:
        entered.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            raise RuntimeError("canary-secret") from None
        return set()

    monkeypatch.setattr(fakes_orchestration.FakeJobStore, "heartbeat", heartbeat)

    async def fn(job: JobRow) -> RunResult:
        await entered.wait()  # the renewal is in flight when the job ends
        db.jobs[1].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1, ingest_heartbeat_s=0.1))
    started = time.monotonic()
    with captured() as events:
        await asyncio.wait_for(w.run_bundle("w:0", await w.claim_bundle("w:0")), 3)
    # at once, not at the wind-down's next re-cancel a lease (0.3 s) later
    assert time.monotonic() - started < 0.15
    assert not named(events, "bundle_helper_crashed")  # it was cancelled, it did not crash
    assert _other_tasks() == []


@pytest.mark.parametrize("helper", ["heartbeat", "shutdown_guard"])
async def test_a_bundle_helper_that_crashed_is_logged_value_free(
    monkeypatch: pytest.MonkeyPatch, helper: str
) -> None:
    db = FakeJobDB()
    db.add(1)
    crashed = asyncio.Event()

    async def boom(self: Worker, *a: Any, **kw: Any) -> None:
        try:
            raise ValueError("canary-secret")
        finally:
            crashed.set()

    monkeypatch.setattr(
        Worker, "_heartbeat" if helper == "heartbeat" else "_stop_after_grace", boom
    )

    async def fn(job: JobRow) -> RunResult:
        await crashed.wait()
        await asyncio.sleep(0.01)
        db.jobs[1].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(db, settings=settings(ingest_bundle_max=1))
    with captured() as events:
        await asyncio.wait_for(
            w.run_bundle("w:0", await w.claim_bundle("w:0"), asyncio.Event()), 3
        )  # the bundle itself ends normally
    (crash,) = named(events, "bundle_helper_crashed")
    assert (crash["helper"], crash["lease_owner"], crash["worker"]) == (helper, "w:0", "w")
    assert (crash["log_level"], crash["error_code"], crash["error_type"]) == (
        "error", "bundle_helper_crashed", "ValueError",
    )  # fmt: skip
    assert isinstance(crash["exc_info"], ValueError)
    assert "canary-secret" not in repr({k: v for k, v in crash.items() if k != "exc_info"})
    assert _other_tasks() == []


async def test_a_dead_heartbeat_does_not_leave_a_lost_job_to_nobody(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A job fenced as lost is left to the heartbeat only while that is alive: with a dead one the
    shutdown guard cancels it again (before: nobody did, the bundle never ended)."""
    db = FakeJobDB()
    db.add(1)
    started, cancelled = swallowing(db, monkeypatch, cancels_to_swallow=1)

    async def dying_beat(
        self: Worker, owner: str, active: dict[int, int], tasks: dict[int, Any], *a: Any, **kw: Any
    ) -> None:
        await started.wait()
        await asyncio.sleep(0.005)
        self._cancel_lost(tasks, 1, active[1])  # fenced as lost (the job swallows it) ...
        # ... and the heartbeat is gone

    monkeypatch.setattr(Worker, "_heartbeat", dying_beat)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    stop = asyncio.Event()
    run = asyncio.create_task(w.run(stop=stop))
    await asyncio.wait_for(cancelled[0].wait(), 2)
    stop.set()
    await asyncio.wait_for(run, 3)
    assert cancelled[1].is_set()


async def test_a_dead_heartbeat_does_not_leave_a_lost_job_to_the_bundle_wind_down_either(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    started, cancelled = swallowing(db, monkeypatch, cancels_to_swallow=1)

    async def dying_beat(
        self: Worker, owner: str, active: dict[int, int], tasks: dict[int, Any], *a: Any, **kw: Any
    ) -> None:
        await started.wait()
        await asyncio.sleep(0.005)
        self._cancel_lost(tasks, 1, active[1])

    monkeypatch.setattr(Worker, "_heartbeat", dying_beat)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    bundle = asyncio.create_task(w.run_bundle("w:0", await w.claim_bundle("w:0")))
    await asyncio.wait_for(cancelled[0].wait(), 2)
    bundle.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(bundle, 3)
    assert cancelled[1].is_set()


async def test_the_shutdown_guard_is_stopped_before_the_wind_down_loop_starts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stop and an outer cancel together: only the wind-down's own clock re-cancels the job (the
    guard's grace pass, 0.05 s later, would end this one at once)."""
    db = FakeJobDB()
    db.add(1)
    started, cancelled = swallowing(db, monkeypatch, cancels_to_swallow=1)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))  # grace 0.05 s, lease 0.3 s
    stop = asyncio.Event()
    bundle = asyncio.create_task(w.run_bundle("w:0", await w.claim_bundle("w:0"), stop))
    await started.wait()
    stop.set()
    bundle.cancel()
    await asyncio.sleep(0.15)  # past the grace, before the first lease
    assert not cancelled[1].is_set() and not bundle.done()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(bundle, 3)
    assert cancelled[1].is_set()


@pytest.mark.parametrize("where", ["refill", "release_duplicate", "slot"])
async def test_a_cancel_that_surfaces_as_an_error_is_not_swallowed(
    monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    """The cancel lands in a database call that fails while it drains: the caller leaves with the
    cancel, it does not log a claim failure and go on."""
    from tests.unit import fakes_orchestration

    db = FakeJobDB()
    db.add(1)
    entered = asyncio.Event()

    async def failing(self: Any, *a: Any, **kw: Any) -> Any:
        entered.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            raise RuntimeError("canary-secret") from None

    w = make_worker(db, settings=lease_settings())
    if where == "refill":
        monkeypatch.setattr(fakes_orchestration.FakeJobStore, "claim", failing)
        coro = w._refill("w:0", 1, [])
    elif where == "release_duplicate":
        monkeypatch.setattr(fakes_orchestration.FakeJobStore, "release", failing)
        coro = w._release_duplicate("w:0", db.jobs[1].row)
    else:
        monkeypatch.setattr(fakes_orchestration.FakeJobStore, "claim", failing)
        coro = w._slot(0, False, asyncio.Event())
    task = asyncio.create_task(coro)
    await asyncio.wait_for(entered.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)  # before: the error was logged and the call went on


# ---- a refill starts its fresh jobs before it hands duplicates back ---------------------------


async def test_a_refills_fresh_jobs_run_before_a_duplicates_hand_back_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.unit.fakes_orchestration import FakeJobStore

    db = FakeJobDB()
    db.add(1, priority=300)
    db.add(3, priority=100)
    release = asyncio.Event()
    fresh_started = asyncio.Event()
    hand_back_started = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 1:
            await release.wait()
        else:
            fresh_started.set()
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    real_claim = FakeJobStore.claim
    real_release = FakeJobStore.release

    async def claim(
        self: FakeJobStore, owner: str, lease_s: float, limit: int, exclude_ids: Any = ()
    ) -> list[JobRow]:
        got = await real_claim(self, owner, lease_s, limit, exclude_ids)
        if 3 in {j.job_id for j in got}:  # the refill: job 3, and wrongly the running job 1 too
            return [db.jobs[1].row, *got]
        return got

    async def hung_release(self: FakeJobStore, job_id: int, owner: str) -> None:
        hand_back_started.set()
        await asyncio.sleep(30)
        await real_release(self, job_id, owner)

    monkeypatch.setattr(FakeJobStore, "claim", claim)
    monkeypatch.setattr(FakeJobStore, "release", hung_release)
    # Job 1 alone first (bundle of one source system: both are 'salesforce', so keep 3 unclaimed).
    db.unclaimable.add(3)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=2))
    run = asyncio.create_task(w.run(once=True))
    await asyncio.sleep(0.05)
    db.unclaimable.discard(3)
    await asyncio.wait_for(hand_back_started.wait(), 2)
    # The duplicate's hand-back is hung (up to half a lease), yet the fresh job already runs.
    assert fresh_started.is_set()
    release.set()
    await asyncio.wait_for(run, 3)


# ---- proof times: the heartbeat never moves one back; a refill's starts at its claim ----------


async def test_a_heartbeat_never_moves_a_proof_time_back() -> None:
    from contextlib import asynccontextmanager, suppress

    w = make_worker(FakeJobDB(), clock=lambda: 50.0, settings=settings(ingest_heartbeat_s=0.001))
    active = {1: 1}
    proven = {1: 100.0}  # a unit's commit proved the lease later than this beat started

    class Store:
        async def heartbeat(self, owner: str, ids: list[int], lease_s: float) -> set[int]:
            return set(ids)

    @asynccontextmanager
    async def jobs(owner: str) -> Any:
        yield Store()

    w._jobs = jobs  # type: ignore[assignment]
    task = asyncio.create_task(w._heartbeat("w:0", active, {}, None, proven))
    await asyncio.sleep(0.05)  # several beats
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task
    assert proven == {1: 100.0}


async def test_a_slow_refill_claim_does_not_postpone_the_new_jobs_first_proof_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The refilled job's lease starts at its claim: its proof time is the clock before the claim."""
    from tests.unit.fakes_orchestration import FakeJobStore

    db = FakeJobDB()
    db.add(1)
    seen = _capture_proven(monkeypatch)
    now = [100.0]
    started = asyncio.Event()
    release = asyncio.Event()
    proof_at_start: dict[int, float] = {}
    refill_claims = [0]
    real_claim = FakeJobStore.claim

    async def claim(self: FakeJobStore, *a: Any, **kw: Any) -> list[JobRow]:
        got = await real_claim(self, *a, **kw)
        if 2 in {j.job_id for j in got}:
            now[0] += 50.0  # the refill claim took 50 s
            refill_claims[0] += 1
        return got

    monkeypatch.setattr(FakeJobStore, "claim", claim)

    async def fn(job: JobRow) -> RunResult:
        if job.job_id == 1:
            started.set()
            await release.wait()
        else:
            proof_at_start[2] = seen["proven"][2]
            release.set()
        db.jobs[job.job_id].status = "succeeded"
        return ok()

    stub_execute(monkeypatch, fn)
    w = make_worker(
        db, clock=lambda: now[0], settings=settings(ingest_bundle_max=2, ingest_heartbeat_s=20)
    )
    run = asyncio.create_task(w.run(once=True))
    await started.wait()
    db.add(2)
    await asyncio.wait_for(run, 3)
    assert refill_claims[0] == 1
    assert proof_at_start == {2: 100.0}  # before: 150.0, the clock after the claim


# ---- a commit that raises reports no lease renewal ---------------------------------------------


@pytest.mark.parametrize("commit_fails", [False, True])
async def test_a_lease_renewal_is_reported_only_once_the_commit_succeeded(
    monkeypatch: pytest.MonkeyPatch, commit_fails: bool
) -> None:
    from contextlib import asynccontextmanager

    from cem.ingestion import store as store_module

    @asynccontextmanager
    async def tx(engine: Any, actor: str) -> Any:
        yield object()
        if commit_fails:  # the commit, on leaving the block, raises
            raise ConnectionError("commit failed")

    async def renewed(conn: Any) -> float | None:
        return time.monotonic()

    monkeypatch.setattr(store_module, "transaction", tx)
    monkeypatch.setattr(store_module, "renew_gated_lease", renewed)
    ages: list[float] = []
    token = LEASE_RENEWED.set(ages.append)
    try:
        uow = store_module.sql_unit_of_work(None)  # type: ignore[arg-type]
        if commit_fails:
            with pytest.raises(ConnectionError):
                async with uow("worker:w1"):
                    pass
        else:
            async with uow("worker:w1"):
                pass
    finally:
        LEASE_RENEWED.reset(token)
    assert len(ages) == (0 if commit_fails else 1)


# ---- I8: Retry-After; M5: a loader that cannot be built; 8: a write the fence refused -------------


async def _failed_with(monkeypatch: pytest.MonkeyPatch, **kw: Any) -> FakeJobDB:
    db = FakeJobDB()
    db.add(1, max_attempts=5)

    async def fn(job: JobRow) -> RunResult:
        return ok("failed", error="HTTPStatusError: 429", **kw)

    stub_execute(monkeypatch, fn)
    await make_worker(db).run(once=True)
    return db


@pytest.mark.parametrize(("retry_after", "lo", "hi"), [(60.0, 60, 75.5), (5000.0, 75, 100.5),
                                                       (1.0, 5, 10.5), (None, 5, 10.5)])  # fmt: skip
async def test_the_retry_delay_is_the_larger_of_backoff_and_retry_after(
    monkeypatch: pytest.MonkeyPatch, retry_after: float | None, lo: float, hi: float
) -> None:
    """Backoff here is 5..10 s (base 10) and the cap ``ingest_retry_max_s`` is 100 s; the attempt is
    counted as for any failure."""
    t0 = datetime.now(UTC)
    db = await _failed_with(monkeypatch, retry_after_s=retry_after)
    r = db.jobs[1]
    assert r.status == "queued" and r.attempts == 1 and r.not_before is not None
    assert lo <= (r.not_before - t0).total_seconds() <= hi


class _BrokenPool(StubPool):
    def __init__(self, exc: Exception) -> None:
        self.exc = exc

    def session_for(self, loader_cls: type) -> None:
        raise self.exc


def _registered(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_mod, "get_loader", lambda system, entity: PagedLoader)


async def test_a_session_that_cannot_be_built_is_retried_like_a_failed_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """M5: missing credentials in ``make_client`` must not leave the job running until its lease
    expires: it is requeued (an attempt counted) with the described error, no crash."""
    db = FakeJobDB()
    db.add(1, max_attempts=5)
    _registered(monkeypatch)
    w = make_worker(db)
    w.pool = _BrokenPool(KeyError("token-secret"))  # type: ignore[assignment]
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    r = db.jobs[1]
    assert (r.status, r.attempts, r.lease_owner) == ("queued", 1, None)
    assert r.last_error is not None and "KeyError" in r.last_error
    assert "token-secret" not in r.last_error
    assert not named(events, "job_crashed") and len(named(events, "job_retry")) == 1
    assert completed(events)["result"] == "retry"


async def test_a_loader_config_error_while_building_the_session_fails_the_job_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion.errors import LoaderConfigError

    db = FakeJobDB()
    db.add(1, max_attempts=5)
    _registered(monkeypatch)
    w = make_worker(db)
    w.pool = _BrokenPool(LoaderConfigError("EXAMPLE_TOKEN is not set"))  # type: ignore[assignment]
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    assert db.jobs[1].status == "failed"
    assert not named(events, "job_crashed") and not named(events, "job_retry")
    assert completed(events)["result"] == "failed"


@pytest.mark.parametrize("kind", ["retry", "fail", "defer"])
async def test_a_write_the_owner_fence_refused_is_logged_as_lost(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Jobs 8: the lease was taken first, so requeue / fail / defer matched nothing; the job is not
    logged as retried, failed or deferred."""
    db = FakeJobDB()
    db.add(1, max_attempts=1 if kind == "fail" else 5)

    async def fn(job: JobRow) -> RunResult:
        db.jobs[1].lease_owner = "someone-else"
        return ok("failed", error="boom", deferred=kind == "defer")

    stub_execute(monkeypatch, fn)
    w = make_worker(db)
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    assert not named(events, "job_retry") and not named(events, "job_failed")
    assert not named(events, "job_deferred") and not named(events, "job_crashed")
    (lost,) = named(events, "job_write_lost")
    assert lost["log_level"] == "warning"
    assert completed(events)["result"] == "lost"
    assert 1 not in w._deferrals


async def test_retry_after_is_jittered_and_still_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_mod, "_RNG", lambda: 1.0)
    t0 = datetime.now(UTC)
    db = await _failed_with(monkeypatch, retry_after_s=60.0)
    assert (db.jobs[1].not_before - t0).total_seconds() == pytest.approx(75, abs=1)  # type: ignore[operator]
    db = await _failed_with(monkeypatch, retry_after_s=95.0)  # 95 * 1.25 > the 100 s cap
    assert (db.jobs[1].not_before - t0).total_seconds() == pytest.approx(100, abs=1)  # type: ignore[operator]
    monkeypatch.setattr(worker_mod, "_RNG", lambda: 0.0)
    db = await _failed_with(monkeypatch, retry_after_s=5000.0)  # beyond the cap: spread below it
    assert (db.jobs[1].not_before - t0).total_seconds() == pytest.approx(75, abs=1)  # type: ignore[operator]


async def test_a_retry_after_equal_to_the_cap_is_waited_in_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker_mod, "_RNG", lambda: 0.0)  # the worst case for a spread
    t0 = datetime.now(UTC)
    db = await _failed_with(monkeypatch, retry_after_s=100.0)  # the cap is 100 s
    assert (db.jobs[1].not_before - t0).total_seconds() == pytest.approx(100, abs=1)  # type: ignore[operator]


async def test_the_setup_failure_code_reaches_the_retry_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1, max_attempts=5)
    _registered(monkeypatch)
    w = make_worker(db)
    w.pool = _BrokenPool(KeyError("x"))  # type: ignore[assignment]
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    assert named(events, "job_retry") and completed(events)["error_code"] == "job_setup_failed"


async def test_a_setup_failure_that_fails_the_job_emits_job_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion.errors import LoaderConfigError

    db = FakeJobDB()
    db.add(1)
    _registered(monkeypatch)
    w = make_worker(db)
    w.pool = _BrokenPool(LoaderConfigError("no token"))  # type: ignore[assignment]
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    (failed,) = named(events, "job_failed")
    assert failed["error_code"] == "job_setup_failed"
    assert completed(events)["error_code"] == "job_setup_failed"


@pytest.mark.parametrize(
    ("exc", "status", "code"),
    [
        (UnknownLoaderError("no loader"), "failed", "unknown_loader"),
        (FeedNotRegisteredError("no feed"), "failed", "feed_not_registered"),
        (FeedDisabledError("off"), "queued", None),
    ],
)
async def test_a_classified_error_raised_while_building_the_loader_keeps_its_handling(
    monkeypatch: pytest.MonkeyPatch, exc: Exception, status: str, code: str | None
) -> None:
    db = FakeJobDB()
    db.add(1, max_attempts=5)
    _registered(monkeypatch)
    w = make_worker(db)
    w.pool = _BrokenPool(exc)  # type: ignore[assignment]
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    r = db.jobs[1]
    assert (r.status, r.attempts) == (status, 1 if status == "failed" else 0)
    assert not named(events, "job_setup_failed") and not named(events, "job_retry")
    if code:
        assert completed(events)["error_code"] == code


async def test_a_run_whose_failed_end_was_refused_is_logged_as_lost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The runner ended the job 'failed' itself (non-retryable) but the fence matched nothing."""
    db = FakeJobDB()
    db.add(1)

    async def fn(job: JobRow) -> RunResult:
        return ok("lost", write_lost=True)

    stub_execute(monkeypatch, fn)
    w = make_worker(db)
    with captured() as events:
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
    assert named(events, "job_write_lost") and not named(events, "job_failed")
    assert completed(events)["result"] == "lost"


# ---- fix round 3: the release's deadline and the wind-down's warnings survive re-cancels ------


def _stubborn_release(monkeypatch: pytest.MonkeyPatch, swallow: int) -> tuple[list[int], Any]:
    """``release_after_cancel`` that swallows its first ``swallow`` cancels (its own half-lease
    timeout's first) and ends on the next. Bounded: ``bail`` ends it, so a red run cannot hang."""
    from tests.unit import fakes_orchestration

    cancels = [0]
    bail = asyncio.Event()

    async def stubborn(self: Any, *a: Any, **kw: Any) -> None:
        while not bail.is_set():
            try:
                await asyncio.wait_for(bail.wait(), 30)
            except asyncio.CancelledError:
                cancels[0] += 1
                if cancels[0] > swallow:
                    raise

    monkeypatch.setattr(fakes_orchestration.FakeJobStore, "release_after_cancel", stubborn)
    return cancels, bail


async def _job_closing_normally(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    started = asyncio.Event()

    async def fn(job: JobRow) -> RunResult:
        started.set()
        await asyncio.sleep(30)
        return ok()

    stub_execute(monkeypatch, fn)
    return started


@pytest.mark.parametrize("swallow", [1, 2])
@pytest.mark.parametrize("how", ["stop", "cancel"])
async def test_a_release_that_swallows_its_timeouts_cancel_ends_through_run(
    monkeypatch: pytest.MonkeyPatch, how: str, swallow: int
) -> None:
    """The guard / wind-down / slot loop re-cancel the job on the lease period; those cancels land
    on the release's waiter and must not restart its own re-cancel deadline."""
    db = FakeJobDB()
    db.add(1)
    started = await _job_closing_normally(monkeypatch)
    cancels, bail = _stubborn_release(monkeypatch, swallow)
    w = make_worker(db, settings=lease_settings(ingest_bundle_max=1))
    stop = asyncio.Event()
    with captured() as events:
        run = asyncio.create_task(w.run(stop=stop))
        try:
            await started.wait()
            if how == "stop":
                stop.set()
            else:
                run.cancel()
            done, _ = await asyncio.wait({run}, timeout=4)
        finally:
            bail.set()  # a red run ends here instead of hanging
            if not run.done():
                run.cancel()
                await asyncio.wait({run}, timeout=2)
    assert done, "run never ended: the release was never cancelled again"
    assert cancels[0] == swallow + 1  # its timeout's cancel, then one per lease past it
    assert len(named(events, "job_release_failed")) == 1
    assert _other_tasks() == []


def _cancel_log(monkeypatch: pytest.MonkeyPatch, swallow: int) -> tuple[asyncio.Event, list[float]]:
    """A job that swallows ``swallow`` cancels and ends on the next; the times it saw them."""
    started = asyncio.Event()
    seen: list[float] = []

    async def fn(job: JobRow) -> RunResult:
        started.set()
        while True:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                seen.append(asyncio.get_running_loop().time())
                if len(seen) > swallow:
                    raise

    stub_execute(monkeypatch, fn)
    return started, seen


@pytest.mark.parametrize("concurrency", [1, 2])
async def test_a_cancelled_run_warns_for_each_recancel_of_a_swallowing_job(
    monkeypatch: pytest.MonkeyPatch, concurrency: int
) -> None:
    db = FakeJobDB()
    db.add(1)
    started, seen = _cancel_log(monkeypatch, 2)
    w = _slot_worker(db, _TrackPool(db))
    with captured() as events:
        run = asyncio.create_task(w.run(concurrency=concurrency))
        await started.wait()
        run.cancel()
        done, _ = await asyncio.wait({run}, timeout=4)
    assert done and len(seen) == 3
    assert [e["job_id"] for e in named(events, "shutdown_job_recancelled")] == [1, 1]  # before: 0


async def test_a_failing_sibling_slot_warns_for_each_recancel_and_the_pool_closes_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.unit import fakes_orchestration

    db = FakeJobDB()
    db.add(1)
    started, seen = _cancel_log(monkeypatch, 2)
    real_claim = fakes_orchestration.FakeJobStore.claim

    async def claim(self: Any, owner: str, *a: Any, **kw: Any) -> Any:
        if owner == "w:1":
            await started.wait()
            raise ConnectionError("db down")
        return await real_claim(self, owner, *a, **kw)

    monkeypatch.setattr(fakes_orchestration.FakeJobStore, "claim", claim)
    ended = asyncio.Event()
    pool = _TrackPool(db, ended)
    w = _slot_worker(db, pool)
    with captured() as events:
        run = asyncio.create_task(w.run(concurrency=2, once=True))
        done, _ = await asyncio.wait({run}, timeout=4)
        if not done:
            run.cancel()
    assert done and isinstance(run.exception(), ConnectionError)
    assert len(seen) == 3
    assert len(named(events, "shutdown_job_recancelled")) == 2  # before: 0
    assert pool.closed_with is not None and pool.closed_with[0] == "queued"
    assert _other_tasks() == []


async def test_two_quick_cancels_of_run_warn_nothing_and_cut_a_close_by_no_more_than_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = FakeJobDB()
    db.add(1)
    started = asyncio.Event()
    seen = [0]

    async def fn(job: JobRow) -> RunResult:
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            seen[0] += 1
            try:
                await asyncio.sleep(0.2)  # the close
            except asyncio.CancelledError:
                seen[0] += 1
            raise
        return ok()

    stub_execute(monkeypatch, fn)
    w = _slot_worker(db, _TrackPool(db))
    with captured() as events:
        run = asyncio.create_task(w.run(concurrency=1))
        await started.wait()
        run.cancel()
        await asyncio.sleep(0.02)
        run.cancel()
        done, _ = await asyncio.wait({run}, timeout=4)
        await asyncio.sleep(0.05)  # an extra cancel microseconds later would show here
    assert done
    assert seen[0] == 2  # the job saw exactly the two cancels sent
    assert not named(events, "shutdown_job_recancelled")


async def test_a_cancelled_run_cancels_a_swallowing_job_once_per_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_run_slots re-cancels on the lease period a moment before the wind-down's own timer: the job
    must see one cancel per lease, not that one and the wind-down's own microseconds later."""
    db = FakeJobDB()
    db.add(1)
    started, seen = _cancel_log(monkeypatch, 2)
    w = _slot_worker(db, _TrackPool(db))
    run = asyncio.create_task(w.run(concurrency=1))
    await started.wait()
    run.cancel()
    done, _ = await asyncio.wait({run}, timeout=4)
    assert done and len(seen) == 3
    assert all(b - a > 0.2 for a, b in itertools.pairwise(seen)), seen


async def test_a_cancelled_run_never_warns_for_a_job_that_already_ended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One bundle, two jobs: job 1 ends on the first cancel, job 2 swallows two. Every re-cancel
    warning names job 2 (a finished job stays in the wind-down's wait set, not to be cancelled)."""
    db = FakeJobDB()
    db.add(1)
    db.add(2)
    started = {1: asyncio.Event(), 2: asyncio.Event()}
    swallowed = [0]

    async def fn(job: JobRow) -> RunResult:
        started[job.job_id].set()
        while True:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                if job.job_id == 1:
                    raise
                swallowed[0] += 1
                if swallowed[0] > 2:
                    raise

    stub_execute(monkeypatch, fn)
    w = _slot_worker(db, _TrackPool(db))
    w.settings = w.settings.model_copy(update={"ingest_bundle_max": 2})
    with captured() as events:
        run = asyncio.create_task(w.run(concurrency=1))
        await asyncio.wait_for(asyncio.gather(*(e.wait() for e in started.values())), 3)
        run.cancel()
        done, _ = await asyncio.wait({run}, timeout=4)
    assert done and swallowed[0] == 3
    assert [e["job_id"] for e in named(events, "shutdown_job_recancelled")] == [2, 2]
