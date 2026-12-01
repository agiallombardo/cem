"""Job queue SQL (landing.ingest_job) against a real PostgreSQL 17."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
import structlog
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction
from cem.ingestion.errors import ConflictingActiveJobError, InvalidJobStateError, JobBusyError
from cem.ingestion.jobs import EnqueueResult, JobStore
from cem.ingestion.store import JobRow, LandingStore
from tests.integration.conftest import Feed, register_feed

pytestmark = pytest.mark.integration


def _now() -> datetime:
    return datetime.now(UTC)


async def _enqueue(
    engine: AsyncEngine, feed: Feed, kind: str = "scheduled", **kw: object
) -> EnqueueResult:
    async with transaction(engine, "test") as conn:
        return await JobStore(conn).enqueue(
            kind=kind,
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by=str(kw.pop("requested_by", "test")),
            **kw,  # type: ignore[arg-type]
        )


async def _claim(
    engine: AsyncEngine, owner: str, limit: int = 10, lease_s: int = 300
) -> list[JobRow]:
    async with transaction(engine, f"worker:{owner}") as conn:
        return await JobStore(conn).claim(owner, lease_s, limit)


async def _row(engine: AsyncEngine, job_id: int) -> dict[str, object]:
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


async def _control(engine: AsyncEngine, job_id: int, action: str) -> JobRow | None:
    """Like ``service.control_job``: the refusal is raised only after the transaction committed."""
    async with transaction(engine, "op") as conn:
        result = await JobStore(conn).control(job_id, action, "op")  # type: ignore[arg-type]
    if result.error is not None:
        raise result.error
    return result.job


# ---- enqueue and coalescing ----------------------------------------------------------------------


async def test_enqueue_creates_a_queued_job(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    r = await _enqueue(engine, feed)
    assert (r.created, r.coalesced, r.status) == (True, False, "queued")
    row = await _row(engine, r.job_id)
    assert (row["kind"], row["lane"], row["status"], row["attempts"]) == (
        "scheduled",
        "delta",
        "queued",
        0,
    )


async def test_manual_merges_into_a_queued_scheduled_job(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    sched = await _enqueue(engine, feed, "scheduled", priority=50)
    manual = await _enqueue(
        engine, feed, "manual", priority=100, start_watermark="wm-9", requested_by="jane"
    )
    assert manual.job_id == sched.job_id
    assert (manual.created, manual.coalesced) == (False, True)
    row = await _row(engine, sched.job_id)
    # the original requester stays (a merge never rewrites who asked first)
    assert (row["kind"], row["priority"], row["start_watermark"], row["requested_by"]) == (
        "manual",
        100,
        "wm-9",
        "test",
    )


async def test_one_active_job_per_lane_and_backfill_runs_alongside(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    delta = await _enqueue(engine, feed, "scheduled")
    again = await _enqueue(engine, feed, "scheduled")
    assert (again.job_id, again.created) == (delta.job_id, False)

    window = {
        "window_from": datetime(2025, 1, 1, tzinfo=UTC),
        "window_to": datetime(2025, 1, 3, tzinfo=UTC),
    }
    bf = await _enqueue(engine, feed, "backfill", **window)
    assert bf.created and bf.job_id != delta.job_id
    bf2 = await _enqueue(engine, feed, "backfill", **window)
    assert (bf2.job_id, bf2.created) == (bf.job_id, False)
    shadow = await _enqueue(engine, feed, "shadow")
    assert shadow.created and shadow.job_id not in (delta.job_id, bf.job_id)

    # the database itself refuses a second active job in a lane
    with pytest.raises(DBAPIError, match="ingest_job_active_uq"):
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "INSERT INTO landing.ingest_job (kind, source_system_id, entity, requested_by) "
                    "VALUES ('manual', :s, :e, 'x')"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )


async def test_start_into_a_running_job_reports_it_as_coalesced(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed, "scheduled")
    claimed = await _claim(engine, "w1")
    assert [j.job_id for j in claimed] == [first.job_id]
    second = await _enqueue(engine, feed, "manual")
    assert (second.job_id, second.created, second.coalesced, second.status) == (
        first.job_id,
        False,
        True,
        "running",
    )


async def test_a_finished_job_frees_the_lane(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed, "scheduled")
    await _control(engine, first.job_id, "cancel")
    second = await _enqueue(engine, feed, "scheduled")
    assert second.created and second.job_id != first.job_id


# ---- claim ---------------------------------------------------------------------------------------


async def test_claim_takes_due_jobs_of_one_source_system_by_priority(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    a = await register_feed(engine, "account")
    a2 = await register_feed(engine, "deal", code=a.code)
    b = await register_feed(engine)
    low = await _enqueue(engine, a, "scheduled", priority=10)
    high = await _enqueue(engine, a2, "scheduled", priority=90)
    other = await _enqueue(engine, b, "scheduled", priority=50)
    delayed_feed = await register_feed(engine, "ticket", code=a.code)
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "INSERT INTO landing.ingest_job (kind, source_system_id, entity, requested_by, "
                "priority, not_before) VALUES ('scheduled', :s, :e, 'x', 99, now() + interval '1 hour')"
            ),
            {"s": delayed_feed.source_system_id, "e": delayed_feed.entity},
        )

    bundle = await _claim(engine, "w1")
    # anchor is the highest-priority DUE job (priority 90, source system a): its siblings come with it,
    # ordered by priority; the other source system and the not-yet-due job stay queued
    assert [j.job_id for j in bundle] == [high.job_id, low.job_id]
    assert {j.source_system for j in bundle} == {a.code}
    for j in bundle:
        assert (j.status, j.attempts, j.lease_owner) == (
            "running",
            0,
            "w1",
        )  # a claim costs nothing
    rest = await _claim(engine, "w2")
    assert [j.job_id for j in rest] == [other.job_id]
    assert await _claim(engine, "w3") == []  # the delayed job is not due


async def test_a_refill_claim_is_global_and_priority_ordered(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """P4/N4: the places a running bundle frees are refilled through the same claim a new bundle
    uses: the most urgent due job of ANY source system first (then up to the limit of its system),
    same lease owner, no attempt counted."""
    a1 = await register_feed(engine, "account")
    a2 = await register_feed(engine, "deal", code=a1.code)
    b = await register_feed(engine)
    first = await _enqueue(engine, a1, "scheduled", priority=50)
    low = await _enqueue(engine, a2, "scheduled", priority=10)
    other = await _enqueue(engine, b, "scheduled", priority=999)  # most urgent, another system
    async with transaction(engine, "worker:w1") as conn:
        got = await JobStore(conn).claim("w1", 300, 1)
    assert [j.job_id for j in got] == [other.job_id]  # not stuck on the bundle's own system
    async with transaction(engine, "worker:w1") as conn:
        got = await JobStore(conn).claim("w1", 300, 5)
    assert [j.job_id for j in got] == [first.job_id, low.job_id]
    assert {j.lease_owner for j in got} == {"w1"} and {j.attempts for j in got} == {0}
    async with transaction(engine, "worker:w1") as conn:
        assert await JobStore(conn).claim("w1", 300, 5) == []


async def test_claim_skips_jobs_of_a_disabled_feed(engine: AsyncEngine, quiet_queue: None) -> None:
    feed = await register_feed(engine)
    await _enqueue(engine, feed)
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text("UPDATE landing.feed SET is_enabled = false WHERE source_system_id = :s"),
            {"s": feed.source_system_id},
        )
    async with transaction(engine, "worker:w1") as conn:
        got = await JobStore(conn).claim("w1", 300, 5)
    assert got == []


async def test_claim_limit_is_honoured(engine: AsyncEngine, quiet_queue: None) -> None:
    f1 = await register_feed(engine, "account")
    f2 = await register_feed(engine, "deal", code=f1.code)
    f3 = await register_feed(engine, "ticket", code=f1.code)
    for f in (f1, f2, f3):
        await _enqueue(engine, f)
    assert len(await _claim(engine, "w1", limit=2)) == 2
    assert len(await _claim(engine, "w2", limit=2)) == 1


async def test_concurrent_claims_never_return_the_same_job(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    first = await register_feed(engine, "account")
    feeds = [first] + [await register_feed(engine, f"e{i}", code=first.code) for i in range(5)]
    ids = {(await _enqueue(engine, f)).job_id for f in feeds}

    # deterministic overlap: claim A is still uncommitted while claim B runs on another connection
    async with transaction(engine, "worker:A") as conn_a:
        got_a = await JobStore(conn_a).claim("A", 300, 3)
        async with transaction(engine, "worker:B") as conn_b:
            got_b = await JobStore(conn_b).claim("B", 300, 3)
    a_ids, b_ids = {j.job_id for j in got_a}, {j.job_id for j in got_b}
    assert len(a_ids) == 3 and len(b_ids) == 3
    assert a_ids.isdisjoint(b_ids)
    assert a_ids | b_ids == ids

    # and under a free race (many claimers, few jobs) each job is still claimed exactly once
    extra = [await register_feed(engine, f"r{i}", code=first.code) for i in range(4)]
    race_ids = {(await _enqueue(engine, f)).job_id for f in extra}
    results = await asyncio.gather(*(_claim(engine, f"c{i}", limit=2) for i in range(6)))
    claimed = [j.job_id for r in results for j in r]
    assert len(claimed) == len(set(claimed))
    assert set(claimed) == race_ids


async def test_paused_and_future_jobs_are_not_claimed(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    await _control(engine, job.job_id, "pause")
    assert await _claim(engine, "w1") == []
    await _control(engine, job.job_id, "resume")
    assert [j.job_id for j in await _claim(engine, "w1")] == [job.job_id]


# ---- heartbeat, reclaim, retry -------------------------------------------------------------------


async def test_heartbeat_extends_only_the_owners_running_leases(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1", lease_s=60)
    before = (await _row(engine, job))["lease_until"]
    async with transaction(engine, "w") as conn:
        assert await JobStore(conn).heartbeat("someone-else", [job], 3600) == set()
        assert await JobStore(conn).heartbeat("w1", [job, job + 10_000], 3600) == {job}
    after = (await _row(engine, job))["lease_until"]
    assert after > before  # type: ignore[operator]


async def test_expired_lease_is_requeued_and_its_batch_closed(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, max_attempts=3)).job_id
    claimed = await _claim(engine, "w1", lease_s=-60)  # already expired
    assert [j.job_id for j in claimed] == [job]
    batch_id = await _open_batch(engine, feed, job)

    # a live lease is left alone
    other = await register_feed(engine)
    live = (await _enqueue(engine, other)).job_id
    await _claim(engine, "w2", lease_s=600)

    async with transaction(engine, "w") as conn:
        await JobStore(conn).reclaim_expired()
    row = await _row(engine, job)
    assert (row["status"], row["lease_owner"], row["lease_until"], row["finished_at"]) == (
        "queued",
        None,
        None,
        None,
    )
    assert row["last_error"] == "worker lease expired"
    assert row["attempts"] == 1  # a reclaimed lease is a crash: it costs an attempt
    assert (await _row(engine, live))["status"] == "running"
    status, error, finished = await _batch(engine, batch_id)
    assert (status, error) == ("failed", "worker lease expired")
    assert finished is not None


async def test_reclaim_leaves_only_the_live_ids_of_the_owner_alone(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """X2: a bundle's refill reclaims with its slot's owner and the bundle's LIVE job ids: a lapsed
    row of that owner whose job is still running here stays 'running' (no attempt), but a lapsed
    row the slot abandoned (not live) and another owner's lapsed row are reclaimed; a plain
    reclaim takes everything."""
    feeds = [await register_feed(engine) for _ in range(3)]
    jobs = [(await _enqueue(engine, f, max_attempts=3)).job_id for f in feeds]
    for owner in ("w:0", "w:0", "w:1"):
        await _claim(engine, owner, limit=1, lease_s=-60)  # one job each, leases already lapsed
    rows = {j: await _row(engine, j) for j in jobs}
    mine = [j for j in jobs if rows[j]["lease_owner"] == "w:0"]
    theirs = next(j for j in jobs if rows[j]["lease_owner"] == "w:1")
    live, abandoned = mine

    async with transaction(engine, "w") as conn:
        got = await JobStore(conn).reclaim_expired(live_owner="w:0", live_ids=[live])
    assert sorted(got) == sorted([abandoned, theirs])
    kept = await _row(engine, live)
    assert (kept["status"], kept["lease_owner"], kept["attempts"]) == ("running", "w:0", 0)
    for j in (abandoned, theirs):
        assert ((r := await _row(engine, j))["status"], r["attempts"]) == ("queued", 1)

    async with transaction(engine, "w") as conn:
        assert await JobStore(conn).reclaim_expired() == [live]  # no live ids: reclaimed too


async def test_claim_never_returns_an_excluded_id(engine: AsyncEngine, quiet_queue: None) -> None:
    """X2: a refill's claim excludes the bundle's live ids, also as the anchor of the claim, so a
    live job another slot put back to 'queued' is not taken back."""
    feed_a = await register_feed(engine)
    feed_b = await register_feed(engine)
    a = (await _enqueue(engine, feed_a, priority=500)).job_id
    b = (await _enqueue(engine, feed_b, priority=10)).job_id
    async with transaction(engine, "w") as conn:
        got = await JobStore(conn).claim("w:0", 300, 5, exclude_ids=[a])
    assert [j.job_id for j in got] == [b]
    assert (await _row(engine, a))["status"] == "queued"


async def test_expired_lease_with_attempts_exhausted_fails_the_job(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, max_attempts=1)).job_id
    await _claim(
        engine, "w1", lease_s=-60
    )  # claiming costs nothing; the reclaim is attempt 1 = max
    batch_id = await _open_batch(engine, feed, job)
    async with transaction(engine, "w") as conn:
        await JobStore(conn).reclaim_expired()
    row = await _row(engine, job)
    assert (row["status"], row["last_error"]) == ("failed", "worker lease expired")
    assert row["finished_at"] is not None and row["lease_owner"] is None
    assert (await _batch(engine, batch_id))[0] == "failed"
    # the lane is free again
    assert (await _enqueue(engine, feed)).created


@pytest.mark.parametrize(
    ("action", "status", "finished"), [("pause", "paused", False), ("cancel", "cancelled", True)]
)
async def test_reclaim_applies_a_pending_control_request(
    engine: AsyncEngine, quiet_queue: None, action: str, status: str, finished: bool
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, max_attempts=3)).job_id
    await _claim(engine, "w1", lease_s=-60)
    await _control(engine, job, action)  # running: only a request is recorded
    async with transaction(engine, "w") as conn:
        await JobStore(conn).reclaim_expired()
    row = await _row(engine, job)
    assert (row["status"], row["control_request"], row["control_requested_by"]) == (
        status,
        None,
        None,
    )
    assert (row["finished_at"] is not None) == finished
    assert row["lease_owner"] is None
    # a paused job is not claimed; resume works as for any paused job
    assert await _claim(engine, "w2") == []


async def test_reclaim_closes_batches_only_of_jobs_it_reclaimed(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """A job whose lease looks expired but whose row is locked by a live page transaction is
    skipped, and its running batch stays open (closing it first would orphan live work)."""
    feed = await register_feed(engine)
    live = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1", lease_s=-60)
    live_batch = await _open_batch(engine, feed, live)
    dead_feed = await register_feed(engine)
    dead = (await _enqueue(engine, dead_feed)).job_id
    await _claim(engine, "w2", lease_s=-60)
    dead_batch = await _open_batch(engine, dead_feed, dead)

    async with transaction(engine, "page") as page:  # the run's page transaction (its real gate)
        assert (await LandingStore(page).job_control(live, "w1"))[0] == "running"
        async with transaction(engine, "w") as conn:
            ids = await asyncio.wait_for(JobStore(conn).reclaim_expired(), 5)
    assert ids == [dead]
    assert (await _batch(engine, live_batch))[0] == "running"
    assert (await _batch(engine, dead_batch))[0] == "failed"
    assert (await _row(engine, live))["status"] == "running"


async def test_heartbeat_does_not_wait_behind_a_page_transaction(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    busy = (await _enqueue(engine, feed)).job_id
    other = await register_feed(engine)
    sibling = (await _enqueue(engine, other)).job_id
    await _claim(engine, "w1", lease_s=60, limit=1)
    await _claim(engine, "w1", lease_s=60, limit=1)
    before = {j: (await _row(engine, j))["lease_until"] for j in (busy, sibling)}

    async with transaction(engine, "page") as page:  # the run's page transaction (its real gate)
        assert (await LandingStore(page).job_control(busy, "w1"))[0] == "running"
        async with transaction(engine, "w") as conn:
            alive = await asyncio.wait_for(JobStore(conn).heartbeat("w1", [busy, sibling], 3600), 5)
        after = {j: (await _row(engine, j))["lease_until"] for j in (busy, sibling)}  # committed
    assert alive == {busy, sibling}  # busy is still ours, not lost
    assert after[sibling] > before[sibling]  # type: ignore[operator]  # the sibling was renewed
    assert after[busy] == before[busy]  # the busy row was skipped: it waits for the next beat


async def test_heartbeat_reports_a_stolen_or_finished_job_as_lost(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    stolen = (await _enqueue(engine, feed)).job_id
    other = await register_feed(engine)
    done = (await _enqueue(engine, other)).job_id
    await _claim(engine, "w1", limit=1)
    await _claim(engine, "w1", limit=1)
    async with transaction(engine, "t") as conn:
        await conn.execute(
            text("UPDATE landing.ingest_job SET lease_owner = 'w2' WHERE job_id = :j"),
            {"j": stolen},
        )
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'succeeded', lease_owner = NULL, "
                "lease_until = NULL, finished_at = now() WHERE job_id = :j"
            ),
            {"j": done},
        )
    async with transaction(engine, "w") as conn:
        assert await JobStore(conn).heartbeat("w1", [stolen, done], 60) == set()


async def test_retry_with_a_delay_waits_and_counts_one_attempt(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1")
    async with transaction(engine, "w") as conn:
        assert await JobStore(conn).requeue(job, "not-the-owner", 600, "x") is False  # ignored
    assert (await _row(engine, job))["status"] == "running"
    async with transaction(engine, "w") as conn:
        assert await JobStore(conn).requeue(job, "w1", 600, "boom") is True
    row = await _row(engine, job)
    assert (row["status"], row["last_error"], row["lease_owner"], row["attempts"]) == (
        "queued",
        "boom",
        None,
        1,
    )
    # the backoff is on the database clock: ~10 minutes ahead of now()
    async with transaction(engine, "t") as conn:
        ahead = (
            await conn.execute(
                text(
                    "SELECT extract(epoch FROM not_before - now()) FROM landing.ingest_job "
                    "WHERE job_id = :j"
                ),
                {"j": job},
            )
        ).scalar_one()
    assert 595 <= float(ahead) <= 600
    assert await _claim(engine, "w2") == []
    async with transaction(engine, "t") as conn:
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET not_before = now() - interval '1 second' "
                "WHERE job_id = :j"
            ),
            {"j": job},
        )
    got = await _claim(engine, "w2")
    assert [j.job_id for j in got] == [job]
    assert got[0].attempts == 1  # the second claim added nothing


async def test_defer_requeues_with_a_delay_and_counts_no_attempt(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """N3: an owner-fenced deferral: queued again after a delay (database clock), attempts untouched,
    however often it repeats; not the owner's call is ignored."""
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, max_attempts=1)).job_id
    for owner in ("w1", "w2", "w3"):
        got = await _claim(engine, owner)
        assert [j.job_id for j in got] == [job]
        async with transaction(engine, "w") as conn:
            assert await JobStore(conn).defer(job, "not-the-owner", 600, "x") is False  # ignored
        assert (await _row(engine, job))["status"] == "running"
        async with transaction(engine, "w") as conn:
            assert await JobStore(conn).defer(job, owner, 600, "partition busy") is True
        row = await _row(engine, job)
        assert (row["status"], row["last_error"], row["lease_owner"], row["attempts"]) == (
            "queued",
            "partition busy",
            None,
            0,
        )
        async with transaction(engine, "t") as conn:
            ahead = (
                await conn.execute(
                    text(
                        "SELECT extract(epoch FROM not_before - now()) FROM landing.ingest_job "
                        "WHERE job_id = :j"
                    ),
                    {"j": job},
                )
            ).scalar_one()
        assert 595 <= float(ahead) <= 600
        assert await _claim(engine, "other") == []  # not due yet
        async with transaction(engine, "t") as conn:
            await conn.execute(
                text("UPDATE landing.ingest_job SET not_before = now() WHERE job_id = :j"),
                {"j": job},
            )


async def test_a_repeated_defer_is_a_no_op(engine: AsyncEngine, quiet_queue: None) -> None:
    """The worker retries a failed defer once: if the first one had committed (a lost
    acknowledgement) the second matches nothing: not_before, last_error and the control log are
    unchanged, and a pending request is honoured once."""
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1")
    await _control(engine, job, "pause")  # a pending request, honoured by the defer itself
    async with transaction(engine, "w") as conn:
        await JobStore(conn).defer(job, "w1", 600, "first")
    before = await _row(engine, job)

    async def honoured() -> int:
        async with transaction(engine, "t") as conn:
            return int(
                (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM landing.ingest_job_control "
                            "WHERE job_id = :j AND outcome = 'honoured'"
                        ),
                        {"j": job},
                    )
                ).scalar_one()
            )

    assert (before["status"], before["last_error"]) == ("paused", "first")
    assert await honoured() == 1
    async with transaction(engine, "w") as conn:
        await JobStore(conn).defer(job, "w1", 900, "second")
    after = await _row(engine, job)
    assert (after["status"], after["last_error"], after["not_before"]) == (
        "paused",
        "first",
        before["not_before"],
    )
    assert await honoured() == 1


@pytest.mark.parametrize(("action", "status"), [("pause", "paused"), ("cancel", "cancelled")])
async def test_requeue_applies_a_pending_control_request(
    engine: AsyncEngine, quiet_queue: None, action: str, status: str
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1")
    await _control(engine, job, action)
    async with transaction(engine, "w") as conn:
        await JobStore(conn).requeue(job, "w1", 30, "boom")
    row = await _row(engine, job)
    assert (row["status"], row["control_request"], row["control_requested_by"]) == (
        status,
        None,
        None,
    )
    assert row["attempts"] == 1 and (row["finished_at"] is not None) == (status == "cancelled")


async def test_release_gives_the_claim_back_and_counts_nothing(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1")
    assert (await _row(engine, job))["attempts"] == 0
    async with transaction(engine, "w") as conn:
        await JobStore(conn).release(job, "not-the-owner")  # ignored
    assert (await _row(engine, job))["status"] == "running"
    async with transaction(engine, "w") as conn:
        await JobStore(conn).release(job, "w1")
        await JobStore(conn).release(job, "w1")  # a second release is a no-op
    row = await _row(engine, job)
    assert (row["status"], row["lease_owner"], row["lease_until"], row["attempts"]) == (
        "queued",
        None,
        None,
        0,
    )
    assert [j.job_id for j in await _claim(engine, "w2")] == [job]  # claimable again at once


async def test_pause_resume_and_release_cycles_never_exhaust_attempts(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, max_attempts=1)).job_id
    for _ in range(3):
        assert [j.job_id for j in await _claim(engine, "w1")] == [job]
        async with transaction(engine, "w") as conn:
            await JobStore(conn).release(job, "w1")
        await _control(engine, job, "pause")
        await _control(engine, job, "resume")
    row = await _row(engine, job)
    assert (row["status"], row["attempts"]) == ("queued", 0)


async def test_fail_marks_the_job_failed_and_finished(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1")
    async with transaction(engine, "w") as conn:
        assert await JobStore(conn).fail(job, "other", "x") is False
        assert await JobStore(conn).fail(job, "w1", "no more") is True
    row = await _row(engine, job)
    assert (row["status"], row["last_error"], row["lease_owner"]) == ("failed", "no more", None)
    assert row["finished_at"] is not None and row["attempts"] == 1


# ---- pause / resume / cancel ---------------------------------------------------------------------


async def test_pause_and_resume_a_queued_job(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    paused = await _control(engine, job, "pause")
    assert paused is not None and paused.status == "paused"
    assert (await _control(engine, job, "pause")).status == "paused"  # type: ignore[union-attr]
    resumed = await _control(engine, job, "resume")
    assert resumed is not None and resumed.status == "queued"


async def test_pause_and_cancel_of_a_running_job_are_requests(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1")
    r = await _control(engine, job, "pause")
    assert r is not None and (r.status, r.control_request) == ("running", "pause")
    r = await _control(engine, job, "resume")  # withdraws the request
    assert r is not None and (r.status, r.control_request) == ("running", None)
    r = await _control(engine, job, "cancel")
    assert r is not None and (r.status, r.control_request) == ("running", "cancel")
    with pytest.raises(InvalidJobStateError):
        await _control(engine, job, "pause")
    with pytest.raises(InvalidJobStateError):
        await _control(engine, job, "resume")
    row = await _row(engine, job)
    assert row["control_requested_by"] == "op"


async def test_cancel_a_queued_or_paused_job_and_terminal_jobs_cannot_reopen(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _control(engine, job, "pause")
    done = await _control(engine, job, "cancel")
    assert done is not None and done.status == "cancelled"
    row = await _row(engine, job)
    assert row["finished_at"] is not None

    assert (await _control(engine, job, "cancel")).status == "cancelled"  # type: ignore[union-attr]
    with pytest.raises(InvalidJobStateError):
        await _control(engine, job, "resume")
    with pytest.raises(InvalidJobStateError):
        await _control(engine, job, "pause")
    # and the trigger holds even against direct SQL
    with pytest.raises(DBAPIError, match="cannot become"):
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET status = 'queued', finished_at = NULL "
                    "WHERE job_id = :j"
                ),
                {"j": job},
            )
    assert await _control(engine, 2_000_000_000, "pause") is None


# ---- coalescing only merges an equivalent request ----------------------------------------------------


async def test_delta_start_with_a_watermark_conflicts_unless_equivalent(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed, "manual", start_watermark="w1", requested_by="ann")
    same = await _enqueue(engine, feed, "manual", start_watermark="w1", requested_by="bob")
    assert (same.job_id, same.created, same.coalesced) == (first.job_id, False, True)
    with pytest.raises(ConflictingActiveJobError) as exc:
        await _enqueue(engine, feed, "manual", start_watermark="w2")
    assert exc.value.active_job_id == first.job_id
    row = await _row(engine, first.job_id)
    assert (row["start_watermark"], row["requested_by"]) == ("w1", "ann")  # untouched

    # running: a watermark that is not the job's own cannot be applied
    await _claim(engine, "w1")
    with pytest.raises(ConflictingActiveJobError):
        await _enqueue(engine, feed, "manual", start_watermark="w2")
    again = await _enqueue(engine, feed, "manual", start_watermark="w1")
    assert (again.created, again.coalesced, again.status) == (False, True, "running")
    plain = await _enqueue(engine, feed, "manual")  # no watermark asked: equivalent
    assert (plain.job_id, plain.status) == (first.job_id, "running")


async def test_a_queued_job_with_progress_keeps_its_start_watermark(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, "scheduled")).job_id
    await _claim(engine, "w1")
    async with transaction(engine, "t") as conn:
        await conn.execute(
            text(
                "INSERT INTO landing.ingest_checkpoint (job_id, watermark, pages_done) "
                "VALUES (:j, 'wm-3', 3)"
            ),
            {"j": job},
        )
    async with transaction(engine, "w") as conn:
        await JobStore(conn).requeue(job, "w1", 0, "boom")
    with pytest.raises(ConflictingActiveJobError):
        await _enqueue(engine, feed, "manual", start_watermark="elsewhere")
    merged = await _enqueue(engine, feed, "manual", priority=200)  # no watermark: merges
    assert merged.job_id == job and merged.coalesced
    assert (await _row(engine, job))["start_watermark"] is None


async def test_backfill_merges_only_the_identical_window(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    w = {
        "window_from": datetime(2025, 1, 1, tzinfo=UTC),
        "window_to": datetime(2025, 1, 3, tzinfo=UTC),
    }
    first = await _enqueue(engine, feed, "backfill", requested_by="ann", **w)
    same = await _enqueue(engine, feed, "backfill", requested_by="bob", priority=50, **w)
    assert (same.job_id, same.created, same.coalesced) == (first.job_id, False, True)
    assert (await _row(engine, first.job_id))["requested_by"] == "ann"
    for other in (
        {**w, "window_to": datetime(2025, 1, 4, tzinfo=UTC)},
        {**w, "window_from": datetime(2024, 12, 31, tzinfo=UTC)},
    ):
        with pytest.raises(ConflictingActiveJobError) as exc:
            await _enqueue(engine, feed, "backfill", **other)
        assert exc.value.active_job_id == first.job_id
    await _claim(engine, "w1")  # running: same window coalesces, another still conflicts
    assert (await _enqueue(engine, feed, "backfill", **w)).status == "running"
    with pytest.raises(ConflictingActiveJobError):
        await _enqueue(
            engine, feed, "backfill", **{**w, "window_to": datetime(2025, 2, 1, tzinfo=UTC)}
        )


async def test_shadow_merges_only_the_same_start_watermark(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    first = await _enqueue(engine, feed, "shadow", start_watermark="a")
    assert (await _enqueue(engine, feed, "shadow", start_watermark="a")).job_id == first.job_id
    with pytest.raises(ConflictingActiveJobError):
        await _enqueue(engine, feed, "shadow", start_watermark="b")


async def test_parity_merges_only_identical_params(engine: AsyncEngine, quiet_queue: None) -> None:
    feed = await register_feed(engine)
    params = {
        "left": {"shadow_job_id": 5},
        "right": {"source_system": "sf", "entity": "a"},
        "compare_mode": "payload_hash",
        "key_map": None,
    }
    first = await _enqueue(engine, feed, "parity", params=params, requested_by="ann")
    same = await _enqueue(engine, feed, "parity", params=dict(params), requested_by="bob")
    assert (same.job_id, same.created, same.coalesced) == (first.job_id, False, True)
    assert (await _row(engine, first.job_id))["requested_by"] == "ann"
    for other in ({**params, "key_map": "m"}, {**params, "compare_mode": "projection_hash"}, {}):
        with pytest.raises(ConflictingActiveJobError) as exc:
            await _enqueue(engine, feed, "parity", params=other)
        assert exc.value.active_job_id == first.job_id
    assert (await _row(engine, first.job_id))["params"] == params  # stored as given


# ---- claim skips feeds that may not run ------------------------------------------------------------


@pytest.mark.parametrize(
    "off",
    [
        "is_enabled = false",
        "retired_at = now()",
        "paused_until = now() + interval '1 hour'",
    ],
)
async def test_claim_skips_jobs_of_a_disabled_retired_or_paused_feed(
    engine: AsyncEngine, quiet_queue: None, off: str
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    on = await register_feed(engine)
    other = (await _enqueue(engine, on, priority=1)).job_id  # lower priority, runnable feed
    async with transaction(engine, "t") as conn:
        await conn.execute(
            text(f"UPDATE landing.feed SET {off} WHERE source_system_id = :s AND entity = :e"),  # noqa: S608
            {"s": feed.source_system_id, "e": feed.entity},
        )
    assert [j.job_id for j in await _claim(engine, "w1")] == [
        other
    ]  # the anchor is not the off feed
    row = await _row(engine, job)
    assert (row["status"], row["attempts"]) == ("queued", 0)  # waits, costs nothing
    async with transaction(engine, "t") as conn:
        await conn.execute(
            text(
                "UPDATE landing.feed SET is_enabled = true, retired_at = NULL, paused_until = NULL "
                "WHERE source_system_id = :s AND entity = :e"
            ),
            {"s": feed.source_system_id, "e": feed.entity},
        )
    assert [j.job_id for j in await _claim(engine, "w2")] == [job]


async def test_claim_does_not_come_back_empty_because_the_anchor_is_locked(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    a = await register_feed(engine)
    b = await register_feed(engine)
    top = (await _enqueue(engine, a, priority=90)).job_id
    rest = (await _enqueue(engine, b, priority=10)).job_id
    async with transaction(engine, "holder") as holder:
        await holder.execute(
            text("SELECT 1 FROM landing.ingest_job WHERE job_id = :j FOR UPDATE"), {"j": top}
        )
        got = await asyncio.wait_for(_claim(engine, "w1"), 5)
    assert [j.job_id for j in got] == [rest]  # moved on to the next due job, not []


async def test_feed_states_last_success_ignores_backfill_and_stopped_batches(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)

    async def batch(kind: str, status: str, ago: str) -> None:
        async with transaction(engine, "t") as conn:
            await conn.execute(
                text(
                    "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, "
                    "started_at, finished_at) VALUES (:s, :e, :k, :st, now() - CAST(:a AS interval), "
                    "CASE WHEN :st = 'running' THEN NULL ELSE now() - CAST(:a AS interval) END)"
                ),
                {"s": feed.source_system_id, "e": feed.entity, "k": kind, "st": status, "a": ago},
            )

    async def last_success() -> datetime | None:
        async with transaction(engine, "t") as conn:
            states = await JobStore(conn).feed_states()
        return next(
            f.last_success_at
            for f in states
            if (f.source_system_id, f.entity) == (feed.source_system_id, feed.entity)
        )

    await batch("backfill", "succeeded", "1 minute")
    await batch("delta", "stopped", "2 minutes")
    assert await last_success() is None  # neither makes the feed current
    await batch("delta", "succeeded", "3 hours")
    got = await last_success()
    assert got is not None and _now() - got > timedelta(hours=2, minutes=59)


# ---- control: stale requests, parity, lock timeout ---------------------------------------------------


async def test_cancel_and_resume_on_a_queued_job_with_a_stale_request(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    other = await register_feed(engine)
    job2 = (await _enqueue(engine, other)).job_id
    async with transaction(engine, "t") as conn:  # a request carried onto a queued row (old data)
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET control_request = 'cancel', "
                "control_requested_by = 'old' WHERE job_id IN (:a, :b)"
            ),
            {"a": job, "b": job2},
        )
    resumed = await _control(engine, job, "resume")
    assert resumed is not None and (resumed.status, resumed.control_request) == ("queued", None)
    cancelled = await _control(engine, job2, "cancel")
    assert cancelled is not None and cancelled.status == "cancelled"
    assert (await _row(engine, job2))["finished_at"] is not None


async def test_a_parity_job_can_be_cancelled_but_not_paused(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, "parity", params={"k": 1})).job_id
    await _claim(engine, "w1")
    with pytest.raises(InvalidJobStateError, match="parity"):
        await _control(engine, job, "pause")
    r = await _control(engine, job, "cancel")
    assert r is not None and (r.status, r.control_request) == ("running", "cancel")


async def test_control_gives_up_on_a_busy_job_with_a_409(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1")
    async with transaction(engine, "page") as page:  # the page transaction's gate
        assert (await LandingStore(page).job_control(job, "w1"))[0] == "running"
        with pytest.raises(JobBusyError, match="busy; retry") as exc:
            await asyncio.wait_for(_control(engine, job, "pause"), 10)
    assert (exc.value.status_code, exc.value.code) == (409, "job_busy")
    r = await _control(engine, job, "pause")  # free again
    assert r is not None and r.control_request == "pause"


# ---- views -----------------------------------------------------------------------------------------


async def test_status_view_counts_queue_state(engine: AsyncEngine, quiet_queue: None) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    other = await register_feed(engine)
    await _enqueue(engine, other)
    async with transaction(engine, "test") as conn:
        queued = (
            await conn.execute(text("SELECT queued FROM landing.v_ingest_status"))
        ).scalar_one()
    assert queued == 2
    await _claim(engine, "w1", lease_s=-60, limit=1)
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(text("SELECT running, expired_leases FROM landing.v_ingest_status"))
        ).one()
    assert tuple(row) == (1, 1)
    assert job  # silence unused


# ---- helpers ---------------------------------------------------------------------------------------


async def _open_batch(engine: AsyncEngine, feed: Feed, job_id: int) -> int:
    async with transaction(engine, "test") as conn:
        batch_id = (
            await conn.execute(
                text(
                    "INSERT INTO landing.load_batch (source_system_id, entity, load_kind) "
                    "VALUES (:s, :e, 'delta') RETURNING load_batch_id"
                ),
                {"s": feed.source_system_id, "e": feed.entity},
            )
        ).scalar_one()
        await conn.execute(
            text(
                "INSERT INTO landing.ingest_job_batch (load_batch_id, job_id, segment) "
                "VALUES (:b, :j, 1)"
            ),
            {"b": batch_id, "j": job_id},
        )
    return int(batch_id)


async def _batch(engine: AsyncEngine, batch_id: int) -> tuple[str, str | None, datetime | None]:
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT status, error, finished_at FROM landing.load_batch WHERE load_batch_id = :b"
                ),
                {"b": batch_id},
            )
        ).one()
    return row[0], row[1], row[2]


async def test_closing_a_batch_that_started_in_the_future_keeps_finished_at_after_it(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """Finding 18: the three batch closes in jobs.py use GREATEST(clock_timestamp(), started_at),
    so a started_at ahead of the database clock cannot trip load_batch_check1."""
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1", lease_s=-60)
    batch_id = await _open_batch(engine, feed, job)
    async with transaction(engine, "t") as conn:
        await conn.execute(
            text(
                "UPDATE landing.load_batch SET started_at = clock_timestamp() + interval '1 hour' "
                "WHERE load_batch_id = :b"
            ),
            {"b": batch_id},
        )
        await JobStore(conn).reclaim_expired()
    status, _, finished = await _batch(engine, batch_id)
    assert status == "failed" and finished is not None
    async with transaction(engine, "t") as conn:
        ok = (
            await conn.execute(
                text(
                    "SELECT finished_at >= started_at FROM landing.load_batch WHERE load_batch_id = :b"
                ),
                {"b": batch_id},
            )
        ).scalar_one()
    assert ok is True


@pytest.mark.parametrize(
    ("close", "status"),
    [
        ("release_after_cancel", "stopped"),  # _CLOSE_CANCELLED_BATCHES
        ("requeue", "failed"),  # _CLOSE_FAILED_RUN_BATCHES
        ("defer", "failed"),
        ("fail", "failed"),
    ],
)
async def test_the_cancelled_and_failed_run_closes_keep_finished_at_after_a_future_start(
    engine: AsyncEngine, quiet_queue: None, close: str, status: str
) -> None:
    """Finding 18, the other closes: the cancelled-run and failed-run closes use the same
    GREATEST(clock_timestamp(), started_at), so a future started_at cannot trip load_batch_check1."""
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    await _claim(engine, "w1")
    batch_id = await _open_batch(engine, feed, job)
    async with transaction(engine, "t") as conn:
        await conn.execute(
            text(
                "UPDATE landing.load_batch SET started_at = clock_timestamp() + interval '1 hour' "
                "WHERE load_batch_id = :b"
            ),
            {"b": batch_id},
        )
        store = JobStore(conn)
        if close == "release_after_cancel":
            assert await store.release_after_cancel(job, "w1")
        elif close == "requeue":
            await store.requeue(job, "w1", 5.0, "boom")
        elif close == "defer":
            await store.defer(job, "w1", 5.0, "held")
        else:
            await store.fail(job, "w1", "boom")
    got, _, finished = await _batch(engine, batch_id)
    assert got == status and finished is not None
    async with transaction(engine, "t") as conn:
        ok = (
            await conn.execute(
                text(
                    "SELECT finished_at >= started_at FROM landing.load_batch WHERE load_batch_id = :b"
                ),
                {"b": batch_id},
            )
        ).scalar_one()
    assert ok is True


# ---- round 5: NULLS LAST, hold-off probe, merge log (findings G7, G1, G4) -------------------------


class _Rollback(Exception):
    pass


async def test_feed_states_last_success_skips_a_row_without_finished_at(
    engine: AsyncEngine,
) -> None:
    """Finding G7: ORDER BY finished_at DESC sorts a NULL first; NULLS LAST (the rule of
    v_feed_health) makes an older real success win. load_batch_check forbids such a row, so the
    test drops that CHECK inside a transaction it rolls back."""
    feed = await register_feed(engine)
    with pytest.raises(_Rollback):
        async with transaction(engine, "t") as conn:
            await conn.execute(
                text("ALTER TABLE landing.load_batch DROP CONSTRAINT load_batch_check")
            )
            for finished in ("3 hours", None):
                await conn.execute(
                    text(
                        "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, "
                        "status, started_at, finished_at) VALUES (:s, :e, 'delta', 'succeeded', "
                        "now() - interval '4 hours', now() - CAST(:ago AS interval))"
                    ),
                    {"s": feed.source_system_id, "e": feed.entity, "ago": finished},
                )
            states = await JobStore(conn).feed_states()
            got = next(f for f in states if f.source_system_id == feed.source_system_id)
            assert got.last_success_at is not None  # the NULL row did not win
            raise _Rollback


async def _terminal_job(
    engine: AsyncEngine, feed: Feed, status: str, created_ago: str, *, kind: str = "scheduled"
) -> None:
    async with transaction(engine, "t") as conn:
        await conn.execute(
            text(
                "INSERT INTO landing.ingest_job (kind, source_system_id, entity, status, "
                "requested_by, created_at, finished_at, window_from, window_to) "
                "VALUES (:k, :s, :e, :st, 'scheduler', now() - CAST(:ago AS interval), "
                "now() - interval '10 seconds', "
                "CASE WHEN :k = 'backfill' THEN now() - interval '2 days' END, "
                "CASE WHEN :k = 'backfill' THEN now() - interval '1 day' END)"
            ),
            {
                "k": kind,
                "s": feed.source_system_id,
                "e": feed.entity,
                "st": status,
                "ago": created_ago,
            },
        )


async def test_feed_states_report_the_recent_delta_jobs_and_their_age(engine: AsyncEngine) -> None:
    """Finding G1: the newest ended delta jobs (never backfill) and the age of the newest, on the
    database clock."""
    feed = await register_feed(engine)
    await _terminal_job(engine, feed, "succeeded", "5 hours")
    await _terminal_job(engine, feed, "failed", "3 hours")
    await _terminal_job(engine, feed, "failed", "2 hours")
    await _terminal_job(engine, feed, "failed", "1 hour", kind="backfill")  # another lane: ignored
    async with transaction(engine, "t") as conn:
        states = await JobStore(conn).feed_states()
    got = next(f for f in states if f.source_system_id == feed.source_system_id)
    assert got.recent_job_statuses == ("failed", "failed", "succeeded")
    assert got.last_job_age_s is not None and 9 < got.last_job_age_s < 120


async def test_feed_states_without_an_ended_job_has_no_hold_off_state(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    await _enqueue(engine, feed)  # queued: not ended
    async with transaction(engine, "t") as conn:
        states = await JobStore(conn).feed_states()
    got = next(f for f in states if f.source_system_id == feed.source_system_id)
    assert (got.recent_job_statuses, got.last_job_age_s) == ((), None)


async def test_the_hold_off_probe_is_bounded_and_uses_the_delta_feed_index(
    engine: AsyncEngine,
) -> None:
    from cem.ingestion.jobs import _FEED_STATES, RECENT_JOBS

    feed = await register_feed(engine)
    for _ in range(RECENT_JOBS + 5):
        await _terminal_job(engine, feed, "failed", "1 hour")
    # Many newer backfill jobs (kept forever): through ingest_job_feed_idx they would sit in front
    # of the delta jobs and make the LIMIT walk past all of them.
    for _ in range(60):
        await _terminal_job(engine, feed, "succeeded", "1 minute", kind="backfill")
    async with transaction(engine, "t") as conn:
        got = next(
            f
            for f in await JobStore(conn).feed_states()
            if f.source_system_id == feed.source_system_id
        )
        assert len(got.recent_job_statuses) == RECENT_JOBS  # bounded
        assert set(got.recent_job_statuses) == {"failed"}  # and never a backfill job
    # The plan the planner picks depends on table statistics left by earlier tests (the first
    # version of this test failed once in the full suite with a Sort on created_at): with few rows
    # per feed a bitmap scan plus a top-N Sort is as cheap as an ordered index scan. What must hold
    # is that an index CAN serve the probe in order. So, in a transaction that is rolled back: drop
    # the other indexes that could answer it, switch off seq scans, bitmap scans and sorts (a
    # missing index still shows as a Sort node, only costlier), and read the executed plan: the
    # delta index, no Sort, and no filter on lane (every entry read is a delta job).
    with pytest.raises(_Rollback):
        async with transaction(engine, "t") as conn:
            for other in ("feed", "source", "status", "created", "kind"):
                await conn.execute(text(f"DROP INDEX landing.ingest_job_{other}_idx"))
            for setting in ("seqscan", "bitmapscan", "sort"):
                await conn.execute(text(f"SET LOCAL enable_{setting} = off"))
            plan = "\n".join(
                r[0] for r in await conn.execute(text("EXPLAIN (ANALYZE) " + _FEED_STATES.text))
            )
            assert "ingest_job_feed_delta_idx" in plan, plan
            assert "Sort Key: j.created_at" not in plan, plan
            assert not [ln for ln in plan.splitlines() if "Filter" in ln and "lane" in ln], plan
            raise _Rollback


async def test_a_merge_that_changes_the_job_is_logged_with_the_merging_actor(
    engine: AsyncEngine,
) -> None:
    """Finding G4: who changed a queued job (kind, priority, start_watermark) is in the control log,
    by field name only; requested_by stays the first requester."""
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, "scheduled", priority=50, requested_by="scheduler")).job_id
    structlog.contextvars.bind_contextvars(request_id="req-merge-1")
    try:
        merged = await _enqueue(
            engine, feed, "manual", priority=100, start_watermark="wm-secret-9", requested_by="jane"
        )
    finally:
        structlog.contextvars.clear_contextvars()
    assert merged.job_id == job and merged.coalesced
    assert set(merged.merged_fields) == {"kind", "priority", "start_watermark"}
    async with transaction(engine, "t") as conn:
        rows = (
            (
                await conn.execute(
                    text("SELECT * FROM landing.ingest_job_control WHERE job_id = :j"), {"j": job}
                )
            )
            .mappings()
            .all()
        )
    (row,) = rows
    assert (row["action"], row["outcome"], row["actor"], row["request_id"]) == (
        "merge",
        "applied",
        "jane",
        "req-merge-1",
    )
    assert sorted(row["changed_fields"]) == ["kind", "priority", "start_watermark"]
    assert "wm-secret-9" not in str(dict(row))  # never a value
    assert (await _row(engine, job))["requested_by"] == "scheduler"


async def test_a_coalesce_that_changes_nothing_writes_no_control_row(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, "scheduled", priority=100)).job_id
    again = await _enqueue(engine, feed, "scheduled", priority=100, requested_by="scheduler")
    assert (again.job_id, again.coalesced, again.merged_fields) == (job, True, ())
    async with transaction(engine, "t") as conn:
        n = (
            await conn.execute(
                text("SELECT count(*) FROM landing.ingest_job_control WHERE job_id = :j"),
                {"j": job},
            )
        ).scalar_one()
    assert n == 0


async def test_a_merge_that_only_pulls_not_before_forward_is_logged(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed, "scheduled")).job_id
    await _claim(engine, "w1")
    async with transaction(engine, "w") as conn:
        await JobStore(conn).requeue(job, "w1", 3600, "boom")  # queued, not_before in an hour
    merged = await _enqueue(engine, feed, "scheduled", requested_by="jane")
    assert merged.merged_fields == ("not_before",)


async def test_a_no_op_merge_from_an_older_transaction_reports_no_change(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """Finding 8: LEAST(not_before, now()) reported a change when the merging transaction began
    before the job's not_before was set (now() is the transaction start). A due job is unchanged."""
    feed = await register_feed(engine)
    async with transaction(engine, "old") as old_conn:
        await old_conn.execute(text("SELECT now()"))  # pin this transaction's start
        await asyncio.sleep(0.05)
        job = (await _enqueue(engine, feed, "scheduled")).job_id  # not_before > old now()
        merged = await JobStore(old_conn).enqueue(
            kind="scheduled",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="scheduler",
        )
    assert (merged.job_id, merged.coalesced, merged.merged_fields) == (job, True, ())


async def test_the_control_log_checks_refuse_a_malformed_merge_row(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    job = (await _enqueue(engine, feed)).job_id
    for action, outcome, fields in (
        ("merge", "applied", None),  # a merge names what it changed
        ("pause", "applied", "{kind}"),  # only a merge does
        ("merge", "applied", "{}"),
        ("merge", "noop", "{kind}"),
        ("merge", "applied", "{watermark_value}"),  # names, not arbitrary text
    ):
        with pytest.raises(DBAPIError):
            async with transaction(engine, "t") as conn:
                await conn.execute(
                    text(
                        "INSERT INTO landing.ingest_job_control (job_id, action, outcome, actor, "
                        "changed_fields) VALUES (:j, :a, :o, 'x', CAST(:f AS text[]))"
                    ),
                    {"j": job, "a": action, "o": outcome, "f": fields},
                )
