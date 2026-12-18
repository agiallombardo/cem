"""The job control log (landing.ingest_job_control) and the load_batch checks, against a real
PostgreSQL 17."""

from __future__ import annotations

import asyncio

import pytest
import structlog
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction
from cem.ingestion.errors import InvalidJobStateError, JobBusyError, JobNotFoundError
from cem.ingestion.jobs import JobStore, record_control
from cem.ingestion.service import control_job
from cem.ingestion.store import LandingStore
from cem.repositories import ingest as repo
from tests.integration.conftest import Feed, mark_running, register_feed

pytestmark = pytest.mark.integration

type Row = tuple[str, str, str, str | None]  # action, outcome, actor, error_code


async def _enqueue(engine: AsyncEngine, feed: Feed, kind: str = "manual", **kw: object) -> int:
    async with transaction(engine, "test") as conn:
        r = await JobStore(conn).enqueue(
            kind=kind,
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="test",
            **kw,  # type: ignore[arg-type]
        )
    return r.job_id


async def _claim(engine: AsyncEngine, owner: str, lease_s: int = 300) -> None:
    async with transaction(engine, f"worker:{owner}") as conn:
        await JobStore(conn).claim(owner, lease_s, 10)


async def _log(engine: AsyncEngine, job_id: int) -> list[Row]:
    async with transaction(engine, "test") as conn:
        rows = await conn.execute(
            text(
                "SELECT action, outcome, actor, error_code FROM landing.ingest_job_control "
                "WHERE job_id = :j ORDER BY control_id"
            ),
            {"j": job_id},
        )
        return [(r[0], r[1], r[2], r[3]) for r in rows]


async def _running_job(engine: AsyncEngine, feed: Feed) -> int:
    job = await _enqueue(engine, feed)
    await _claim(engine, "w1")
    return job


# ---- one row per control call -------------------------------------------------------------------


async def test_every_control_outcome_writes_exactly_one_row_with_the_actor(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)

    await control_job(engine, "app/jane", job, "pause")  # queued: applied at once
    await control_job(engine, "app/jane", job, "pause")  # already paused: noop
    await control_job(engine, "cli/bob", job, "resume")  # paused: applied
    await _claim(engine, "w1")  # running now
    await control_job(engine, "app/jane", job, "pause")  # running: requested
    await control_job(engine, "cli/bob", job, "resume")  # withdraws the request: applied
    await control_job(engine, "app/jane", job, "cancel")  # running: requested
    await control_job(engine, "app/jane", job, "cancel")  # already requested: noop
    with pytest.raises(InvalidJobStateError):
        await control_job(engine, "app/jane", job, "pause")  # being cancelled: refused

    assert await _log(engine, job) == [
        ("pause", "applied", "app/jane", None),
        ("pause", "noop", "app/jane", None),
        ("resume", "applied", "cli/bob", None),
        ("pause", "requested", "app/jane", None),
        ("resume", "applied", "cli/bob", None),
        ("cancel", "requested", "app/jane", None),
        ("cancel", "noop", "app/jane", None),
        ("pause", "refused", "app/jane", "invalid_job_state"),
    ]


async def test_a_refusal_is_committed_even_though_the_call_raises(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    await control_job(engine, "app/jane", job, "cancel")
    with pytest.raises(InvalidJobStateError, match="cancelled"):
        await control_job(engine, "app/jane", job, "resume")
    assert (await _log(engine, job))[-1] == ("resume", "refused", "app/jane", "invalid_job_state")


async def test_a_parity_pause_refusal_is_logged(engine: AsyncEngine, quiet_queue: None) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed, "parity", params={"k": 1})
    await _claim(engine, "w1")
    with pytest.raises(InvalidJobStateError, match="parity"):
        await control_job(engine, "app/jane", job, "pause")
    assert await _log(engine, job) == [("pause", "refused", "app/jane", "invalid_job_state")]


async def test_the_busy_job_is_409_job_busy_after_bounded_tries_and_logged_once(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _running_job(engine, feed)
    async with transaction(engine, "page") as page:  # the page transaction's gate
        assert (await LandingStore(page).job_control(job, "w1"))[0] == "running"
        with pytest.raises(JobBusyError, match="busy") as exc:
            await asyncio.wait_for(control_job(engine, "app/jane", job, "pause"), 30)
    assert (exc.value.status_code, exc.value.code) == (409, "job_busy")
    assert exc.value.retry_after_s >= 1
    # Three tries, one row: only the last one writes the refusal.
    assert await _log(engine, job) == [("pause", "refused", "app/jane", "job_busy")]
    await control_job(engine, "app/jane", job, "pause")  # free again
    assert (await _log(engine, job))[-1] == ("pause", "requested", "app/jane", None)


async def test_a_job_that_frees_up_during_the_retries_is_controlled_without_a_refusal(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    feed = await register_feed(engine)
    job = await _running_job(engine, feed)
    release = asyncio.Event()
    tries: list[bool] = []
    real = JobStore.control

    async def counting(self: JobStore, *a: object, **kw: object) -> object:
        tries.append(bool(kw.get("record_busy")))
        if len(tries) == 2:  # the page transaction ends between the first and the second try
            release.set()
        return await real(self, *a, **kw)  # type: ignore[arg-type]

    monkeypatch.setattr(JobStore, "control", counting)

    async def page_tx() -> None:
        async with transaction(engine, "page") as page:
            await LandingStore(page).job_control(job, "w1")
            await release.wait()

    holder = asyncio.create_task(page_tx())
    await asyncio.sleep(0.3)  # the page transaction holds the row
    await asyncio.wait_for(control_job(engine, "app/jane", job, "pause"), 30)
    await holder
    assert tries == [False, False] and len(tries) == 2
    assert await _log(engine, job) == [("pause", "requested", "app/jane", None)]


async def test_a_lock_timeout_on_the_refusal_insert_is_also_job_busy(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """The refusal row is written in its own savepoint; if THAT statement hits the lock timeout the
    answer is still job_busy (no row), never a 500."""
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed, "parity", params={"k": 1})
    await _claim(engine, "w1")  # a parity pause is refused (invalid_job_state)
    # Make the INSERT wait: another transaction holds the table in an exclusive mode.
    async with transaction(engine, "op") as conn, transaction(engine, "blocker") as blocker:
        await blocker.execute(
            text("LOCK TABLE landing.ingest_job_control IN ACCESS EXCLUSIVE MODE")
        )
        result = await JobStore(conn).control(job, "pause", "app/jane")
    assert result.outcome == "refused" and isinstance(result.error, JobBusyError)
    assert await _log(engine, job) == []  # nothing was written; the transaction stayed usable


async def test_an_unknown_job_logs_nothing_and_raises_404(engine: AsyncEngine) -> None:
    with pytest.raises(JobNotFoundError):
        await control_job(engine, "app/jane", 2_000_000_000, "pause")


async def test_request_id_comes_from_the_log_context(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    structlog.contextvars.bind_contextvars(request_id="req-1")
    try:
        await control_job(engine, "app/jane", job, "pause")
        async with transaction(engine, "test") as conn:
            await record_control(conn, job, "resume", "applied", "cli/x", request_id="explicit")
    finally:
        structlog.contextvars.clear_contextvars()
    async with transaction(engine, "test") as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT actor, request_id FROM landing.ingest_job_control "
                    "WHERE job_id = :j ORDER BY control_id"
                ),
                {"j": job},
            )
        ).all()
    assert [tuple(r) for r in rows] == [("app/jane", "req-1"), ("cli/x", "explicit")]


async def test_an_over_long_actor_or_request_id_is_refused_not_clipped(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    with pytest.raises(ValueError, match="actor"):
        await control_job(engine, "app/" + "j" * 400, job, "pause")
    async with transaction(engine, "test") as conn:
        with pytest.raises(ValueError, match="request_id"):
            await record_control(conn, job, "resume", "applied", "cli/x", request_id="r" * 129)
        with pytest.raises(ValueError, match="actor"):
            await record_control(conn, job, "resume", "applied", "x" * 201)
        await record_control(conn, job, "resume", "applied", "x" * 200, request_id="r" * 128)
    # the refused control call changed nothing and logged nothing; the exact-limit row is whole
    rows = await _log(engine, job)
    assert [(r[0], r[1], len(r[2])) for r in rows] == [("resume", "applied", 200)]


async def test_the_log_is_append_only_and_checks_its_rows(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    await control_job(engine, "app/jane", job, "pause")
    with pytest.raises(DBAPIError, match="append-only"):
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text("UPDATE landing.ingest_job_control SET actor = 'x' WHERE job_id = :j"),
                {"j": job},
            )
    with pytest.raises(IntegrityError):  # refused <=> error_code
        async with transaction(engine, "test") as conn:
            await record_control(conn, job, "pause", "refused", "x")


# ---- 'honoured' when a worker applies a pending request ---------------------------------------


@pytest.mark.parametrize(("action", "status"), [("pause", "paused"), ("cancel", "cancelled")])
@pytest.mark.parametrize("how", ["requeue", "release", "reclaim"])
async def test_a_request_applied_by_requeue_release_or_reclaim_is_honoured(
    engine: AsyncEngine, quiet_queue: None, how: str, action: str, status: str
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed, max_attempts=3)
    await _claim(engine, "w1", lease_s=-60 if how == "reclaim" else 300)
    await control_job(engine, "app/jane", job, action)  # type: ignore[arg-type]
    async with transaction(engine, "w") as conn:
        store = JobStore(conn)
        if how == "requeue":
            await store.requeue(job, "w1", 0, "boom")
        elif how == "release":
            await store.release(job, "w1")
        else:
            assert job in await store.reclaim_expired()
    async with transaction(engine, "test") as conn:
        got = (
            await conn.execute(
                text("SELECT status, control_request FROM landing.ingest_job WHERE job_id = :j"),
                {"j": job},
            )
        ).one()
    assert tuple(got) == (status, None)
    assert await _log(engine, job) == [
        (action, "requested", "app/jane", None),
        (action, "honoured", "app/jane", None),  # the requester, not the worker
    ]


async def test_a_job_without_a_request_gets_no_honoured_row(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    await _claim(engine, "w1")
    async with transaction(engine, "w") as conn:
        await JobStore(conn).requeue(job, "w1", 0, "boom")
        await JobStore(conn).release(job, "not-the-owner")
    assert await _log(engine, job) == []


async def test_a_pause_dropped_because_attempts_ran_out_is_logged_as_dropped(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed, max_attempts=1)
    await _claim(engine, "w1", lease_s=-60)
    await control_job(engine, "app/jane", job, "pause")
    async with transaction(engine, "w") as conn:
        await JobStore(conn).reclaim_expired()
    async with transaction(engine, "test") as conn:
        status = (
            await conn.execute(
                text("SELECT status FROM landing.ingest_job WHERE job_id = :j"), {"j": job}
            )
        ).scalar_one()
    assert status == "failed"
    assert await _log(engine, job) == [
        ("pause", "requested", "app/jane", None),
        ("pause", "dropped", "app/jane", None),  # the request never took effect: said so
    ]


@pytest.mark.parametrize("action", ["pause", "cancel"])
async def test_a_failing_job_drops_its_pending_request_and_says_so(
    engine: AsyncEngine, quiet_queue: None, action: str
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    await _claim(engine, "w1")
    await control_job(engine, "app/jane", job, action)  # type: ignore[arg-type]
    async with transaction(engine, "w") as conn:
        await JobStore(conn).fail(job, "w1", "boom")
    assert await _log(engine, job) == [
        (action, "requested", "app/jane", None),
        (action, "dropped", "app/jane", None),  # the requester, not the worker
    ]


async def test_a_failing_job_without_a_request_logs_nothing_and_a_foreign_owner_is_fenced(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    await _claim(engine, "w1")
    await control_job(engine, "app/jane", job, "pause")
    async with transaction(engine, "w") as conn:
        await JobStore(conn).fail(job, "someone-else", "boom")  # not the owner
    assert await _log(engine, job) == [("pause", "requested", "app/jane", None)]


async def test_a_reclaim_that_cancels_is_honoured_even_when_attempts_ran_out(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed, max_attempts=1)
    await _claim(engine, "w1", lease_s=-60)
    await control_job(engine, "app/jane", job, "cancel")
    async with transaction(engine, "w") as conn:
        await JobStore(conn).reclaim_expired()
    assert await _log(engine, job) == [
        ("cancel", "requested", "app/jane", None),
        ("cancel", "honoured", "app/jane", None),
    ]


# ---- finished_at comes from the database clock (not a caller's datetime) -------------------------


async def test_finished_at_of_fail_and_cancel_now_is_the_database_clock(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    failing = await _enqueue(engine, feed)
    await _claim(engine, "w1")
    async with transaction(engine, "w") as conn:
        await JobStore(conn).fail(failing, "w1", "boom")
    feed2 = await register_feed(engine, entity="other")
    cancelled = await _enqueue(engine, feed2)
    async with transaction(engine, "op") as conn:
        await JobStore(conn).control(cancelled, "cancel", "app/jane")
    async with transaction(engine, "test") as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT status, finished_at > now() - interval '1 minute' FROM "
                    "landing.ingest_job WHERE job_id IN (:a, :b) ORDER BY job_id"
                ),
                {"a": failing, "b": cancelled},
            )
        ).all()
    assert [tuple(r) for r in rows] == [("failed", True), ("cancelled", True)]


# ---- the history as the API / CLI read it -------------------------------------------------------


async def test_list_job_controls_returns_the_history_oldest_first(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    await control_job(engine, "app/jane", job, "pause")
    await control_job(engine, "cli/bob", job, "resume")
    await control_job(engine, "cli/bob", job, "cancel")
    with pytest.raises(InvalidJobStateError):
        await control_job(engine, "cli/bob", job, "pause")
    async with transaction(engine, "test") as conn:
        rows, next_cursor = await repo.list_job_controls(conn, job)
    assert next_cursor is None
    assert [(r.action, r.outcome, r.actor, r.error_code) for r in rows] == [
        ("pause", "applied", "app/jane", None),
        ("resume", "applied", "cli/bob", None),
        ("cancel", "applied", "cli/bob", None),
        ("pause", "refused", "cli/bob", "invalid_job_state"),
    ]
    assert [r.at for r in rows] == sorted(r.at for r in rows)
    assert all(r.control_id for r in rows)


async def test_list_job_controls_pages_on_control_id(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed)
    for action in ("pause", "resume", "pause", "resume", "pause"):
        await control_job(engine, "app/jane", job, action)  # type: ignore[arg-type]
    seen: list[int] = []
    cursor: str | None = None
    for expected_len in (2, 2, 1):
        async with transaction(engine, "test") as conn:
            rows, cursor = await repo.list_job_controls(conn, job, limit=2, cursor=cursor)
        assert len(rows) == expected_len
        seen += [r.control_id for r in rows]
    assert cursor is None and seen == sorted(seen) and len(set(seen)) == 5


# ---- reclaim's dead-batch close (schema revision 8: finished_at >= started_at) -----------------


async def test_reclaim_closes_dead_batches_with_finished_at_not_before_started_at(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed, max_attempts=3)
    await _claim(engine, "w1", lease_s=-60)
    # The reclaim transaction starts FIRST (now() is fixed at its start); the batch is opened and
    # committed by another transaction afterwards, so its started_at is later than that now().
    async with transaction(engine, "w") as old_tx:
        await old_tx.execute(text("SELECT 1"))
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
                {"b": batch_id, "j": job},
            )
        assert job in await JobStore(old_tx).reclaim_expired()
    async with transaction(engine, "test") as conn:
        status, started, finished = (
            await conn.execute(
                text(
                    "SELECT status, started_at, finished_at FROM landing.load_batch "
                    "WHERE load_batch_id = :b"
                ),
                {"b": batch_id},
            )
        ).one()
    assert status == "failed" and finished is not None
    assert finished >= started


# ---- the CHECK on shadow_purge_started_at -------------------------------------------


@pytest.mark.parametrize(
    ("kind", "finished"),
    [("manual", True), ("shadow", False)],
    ids=["not a shadow job", "shadow job not finished"],
)
async def test_the_shadow_purge_started_check_rejects_a_bad_row(
    engine: AsyncEngine, quiet_queue: None, kind: str, finished: bool
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed, kind)
    if finished:  # only a running job can become succeeded: claim it first
        async with transaction(engine, "test") as conn:
            await mark_running(conn, job)
    with pytest.raises(IntegrityError, match="shadow_purge_started_at_check"):
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET shadow_purge_started_at = now(), "
                    "status = CASE WHEN :f THEN 'succeeded' ELSE status END, "
                    "lease_owner = CASE WHEN :f THEN NULL ELSE lease_owner END, "
                    "lease_until = CASE WHEN :f THEN NULL ELSE lease_until END, "
                    "finished_at = CASE WHEN :f THEN now() END WHERE job_id = :j"
                ),
                {"j": job, "f": finished},
            )


async def test_the_shadow_purge_started_check_accepts_a_finished_shadow_job(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    feed = await register_feed(engine)
    job = await _enqueue(engine, feed, "shadow")
    async with transaction(engine, "test") as conn:
        await mark_running(conn, job)
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'succeeded', lease_owner = NULL, lease_until = NULL, "
                "finished_at = now(), shadow_purge_started_at = now() WHERE job_id = :j"
            ),
            {"j": job},
        )


async def test_a_cancel_that_replaces_a_pending_pause_logs_the_pause_as_dropped(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """The pause never took effect, so its 'requested' row gets an ending: 'dropped', the actor of
    whoever asked for the pause, written before the cancel's own 'requested' row."""
    feed = await register_feed(engine)
    job = await _running_job(engine, feed)
    await control_job(engine, "app/pat", job, "pause")
    await control_job(engine, "app/jane", job, "cancel")
    assert await _log(engine, job) == [
        ("pause", "requested", "app/pat", None),
        ("pause", "dropped", "app/pat", None),
        ("cancel", "requested", "app/jane", None),
    ]
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT control_request, control_requested_by FROM landing.ingest_job "
                    "WHERE job_id = :j"
                ),
                {"j": job},
            )
        ).one()
    assert tuple(row) == ("cancel", "app/jane")
    # A cancel with no pending pause drops nothing; a repeated cancel is a noop.
    other = await register_feed(engine)
    job2 = await _running_job(engine, other)
    await control_job(engine, "app/jane", job2, "cancel")
    assert await _log(engine, job2) == [("cancel", "requested", "app/jane", None)]
