"""Worker orchestration: claim -> run -> heartbeat -> complete/retry/fail, lease loss, shutdown."""

from __future__ import annotations

import asyncio
import re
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
from cem.ingestion.store import JobRow
from cem.ingestion.worker import Worker, new_worker_id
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
    for _ in range(4):
        db.jobs[1].not_before = None
        t0 = datetime.now(UTC)
        await w.run_bundle("w:0", await w.claim_bundle("w:0"))
        r = db.jobs[1]
        assert (r.status, r.attempts, r.last_error, r.lease_owner) == ("queued", 0, "busy", None)
        assert r.not_before is not None and 5 <= (r.not_before - t0).total_seconds() <= 10.5
    assert db.refused == []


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


async def test_a_finished_job_is_replaced_by_more_due_jobs_of_the_same_system(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One long job must not leave the bundle's other places idle: as the short ones end, more due
    jobs of the same source system are claimed into their places, never above bundle_max."""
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
