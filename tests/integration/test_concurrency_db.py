"""Two-connection races from the 2026-11-28 database-architect review (I-C1, I-C2, I-C3), against PG17.

Each test holds one transaction open while a second connection acts, so the interleaving is
deterministic. They fail on code that does not match the schema's locking and pass on the matching Python.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, PendingRollbackError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from cem.db.transaction import apply_session_settings, transaction
from cem.ingestion import store as store_module
from cem.ingestion.errors import ShadowPurgedError
from cem.ingestion.jobs import JobStore
from cem.ingestion.parity_store import ParityRunRow, ParityStore, Side
from cem.ingestion.runner import _verdict
from cem.ingestion.scheduler import purge_shadow
from cem.ingestion.service import ParitySpec, SideSpec, _resolve_side, start_job
from cem.ingestion.store import LandingStore, sql_unit_of_work
from tests.integration.conftest import Feed, register_feed
from tests.integration.test_retention_db import _count, _shadow_job

pytestmark = pytest.mark.integration

_PURGE_BEGIN = text(
    "SELECT job_id, state FROM landing.shadow_purge_begin(make_interval(days => 30), :j)"
)
_INSERT_PARITY = text(
    "INSERT INTO landing.parity_run (job_id, left_source_system_id, left_entity, "
    "left_shadow_job_id, right_source_system_id, right_entity, compare_mode) "
    "VALUES (:j, :ls, :le, :sj, :rs, :re, 'payload_hash') RETURNING parity_id"
)


async def _open_purge_call(
    engine: AsyncEngine, job_id: int
) -> tuple[AsyncConnection, tuple[int, str]]:
    """Step 1 of the purge (``shadow_purge_begin``) whose transaction stays open (uncommitted): it
    holds the job row lock. Returns the connection and ``(job_id, partition state)``."""
    conn = await engine.connect()
    await conn.begin()
    await apply_session_settings(conn, "scheduler")
    row = (await conn.execute(_PURGE_BEGIN, {"j": job_id})).one()
    return conn, (int(row[0]), str(row[1]))


async def _pid(conn: AsyncConnection) -> int:
    return int((await conn.execute(text("SELECT pg_backend_pid()"))).scalar_one())


async def _blocked_by(
    engine: AsyncEngine, blocker_pid: int, task: asyncio.Future[object] | None = None
) -> bool:
    """Poll until some backend waits on ``blocker_pid`` (True) or ``task`` finished (False)."""
    loop = asyncio.get_running_loop()
    end = loop.time() + 10
    while loop.time() < end:
        async with engine.connect() as conn:
            waiting = (
                await conn.execute(
                    text(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE CAST(:b AS integer) = ANY(pg_blocking_pids(pid))"
                    ),
                    {"b": blocker_pid},
                )
            ).scalar_one()
        if waiting:
            return True
        if task is not None and task.done():
            return False
        await asyncio.sleep(0.02)
    raise AssertionError("nothing blocked on the held transaction, and the task did not finish")


async def _parity_job(engine: AsyncEngine, feed: Feed) -> int:
    async with transaction(engine, "test") as conn:
        return (
            await JobStore(conn).enqueue(
                kind="parity",
                source_system_id=feed.source_system_id,
                entity=feed.entity,
                requested_by="test",
            )
        ).job_id


async def _insert_parity_run(
    engine: AsyncEngine, pj: int, left: Feed, right: Feed, shadow: int
) -> None:
    async with transaction(engine, "test") as conn:
        await conn.execute(
            _INSERT_PARITY,
            {
                "j": pj,
                "ls": left.source_system_id,
                "le": left.entity,
                "sj": shadow,
                "rs": right.source_system_id,
                "re": right.entity,
            },
        )


async def test_parity_run_waits_for_an_in_flight_purge_and_is_then_refused(
    engine: AsyncEngine,
) -> None:
    """I-C1: a parity run cannot be created against a job a purge call holds."""
    left, right = await register_feed(engine), await register_feed(engine)
    shadow = await _shadow_job(engine, left, age_days=50, keys=6)
    pj = await _parity_job(engine, left)

    purge_conn, (got_job, state) = await _open_purge_call(engine, shadow)
    assert (got_job, state) == (shadow, "attached")  # begun, uncommitted
    try:
        task = asyncio.ensure_future(_insert_parity_run(engine, pj, left, right, shadow))
        # The run must wait on the purge's row lock, not commit against a half-purged job. Note
        # that `_blocked_by` is satisfied by ANY wait on the purge's connection: it can also come
        # from the FK's KEY SHARE lock on the job row, not only from the guard under test. The
        # final `raises(match="purged")` is what catches the bug (a run accepted against a purged
        # job would not raise).
        assert await _blocked_by(engine, await _pid(purge_conn), task), (
            "parity run was accepted while a purge call held the shadow job"
        )
    finally:
        await purge_conn.commit()
        await purge_conn.close()
    with pytest.raises(DBAPIError, match="purged"):
        await task
    assert (
        await _count(engine, "SELECT count(*) FROM landing.parity_run WHERE job_id = :j", j=pj) == 0
    )


async def test_parity_run_is_refused_after_a_purge_started_even_unfinished(
    engine: AsyncEngine,
) -> None:
    """I-C1: once a purge call committed (job not finished) the job is no longer a parity side,
    in the trigger and in the service / store checks."""
    left, right = await register_feed(engine), await register_feed(engine)
    shadow = await _shadow_job(engine, left, age_days=50, keys=6)
    pj = await _parity_job(engine, left)
    conn, (got_job, _) = await _open_purge_call(engine, shadow)
    await conn.commit()
    await conn.close()
    assert got_job == shadow  # begun and committed, but the partition was not dropped
    assert (
        await _count(
            engine,
            "SELECT count(*) FROM landing.ingest_job WHERE job_id = :j AND shadow_purged_at IS NULL",
            j=shadow,
        )
        == 1
    )  # still unfinished

    with pytest.raises(DBAPIError, match="purged"):
        await _insert_parity_run(engine, pj, left, right, shadow)

    async with transaction(engine, "test") as conn2:
        with pytest.raises(ShadowPurgedError):
            await _resolve_side(conn2, SideSpec(shadow_job_id=shadow))


async def test_two_concurrent_purgers_never_take_the_same_job_and_never_stamp_early(
    engine: AsyncEngine,
) -> None:
    """I-C2: caller B, concurrent with A (whose begin transaction holds the job), skips A's job (it
    takes another due job or none) and nothing is stamped before the partition is gone."""
    feed = await register_feed(engine)
    shadow = await _shadow_job(engine, feed, age_days=50, keys=6)
    a_conn, (a_job, _) = await _open_purge_call(engine, shadow)
    assert a_job == shadow

    async def caller_b() -> list[tuple[int, str]]:
        async with transaction(engine, "scheduler") as conn:
            rows = (await conn.execute(_PURGE_BEGIN, {"j": shadow})).all()
        return [(int(r[0]), str(r[1])) for r in rows]

    b_task = asyncio.ensure_future(caller_b())
    # B must not block on A (SKIP LOCKED) and must not get A's job.
    assert await b_task == []
    await a_conn.commit()
    await a_conn.close()

    stamped = (
        "SELECT count(*) FROM landing.ingest_job WHERE job_id = :j AND shadow_purged_at IS NOT NULL"
    )
    assert await _count(engine, stamped, j=shadow) == 0  # begin alone stamps nothing
    assert (
        await _count(
            engine, "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j", j=shadow
        )
        == 6
    )

    # the purge, resumed by the next caller (the job is still due), finishes it
    await purge_shadow(engine, 30)
    assert await _count(engine, stamped, j=shadow) == 1
    assert (
        await _count(
            engine, "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j", j=shadow
        )
        == 0
    )


async def test_a_parity_start_that_waits_on_a_purge_is_refused_as_shadow_purged(
    engine: AsyncEngine,
) -> None:
    """#3: the service's own checks pass (the purge is uncommitted), the run insert waits on the
    purge's row lock, then the trigger refuses: that is ShadowPurgedError (API 409), not a 500."""
    left, right = await register_feed(engine), await register_feed(engine)
    shadow = await _shadow_job(engine, left, age_days=50, keys=6)
    purge_conn, (got_job, _) = await _open_purge_call(engine, shadow)
    assert got_job == shadow
    try:
        task = asyncio.ensure_future(
            start_job(
                engine,
                "test",
                kind="parity",
                source_system=left.code,
                entity=left.entity,
                parity=ParitySpec(
                    left=SideSpec(shadow_job_id=shadow),
                    right=SideSpec(source_system=right.code, entity=right.entity),
                ),
            )
        )
        assert await _blocked_by(engine, await _pid(purge_conn), task)
    finally:
        await purge_conn.commit()
        await purge_conn.close()
    with pytest.raises(ShadowPurgedError) as exc:
        await task
    assert (exc.value.status_code, exc.value.code) == (409, "shadow_purged")
    assert (
        await _count(
            engine,
            "SELECT count(*) FROM landing.ingest_job WHERE kind = 'parity' "
            "AND source_system_id = :s",
            s=left.source_system_id,
        )
        == 0
    )  # the whole start rolled back


async def test_side_check_waits_for_an_in_flight_purge_batch_then_refuses(
    engine: AsyncEngine,
) -> None:
    """#1b: the parity worker's side check (FOR KEY SHARE) waits for a purge batch holding the job,
    then sees shadow_purge_started_at, instead of reading the pre-purge version."""
    left, right = await register_feed(engine), await register_feed(engine)
    shadow = await _shadow_job(engine, left, age_days=50, keys=6)
    run = ParityRunRow(
        0,
        Side(left.source_system_id, left.entity, shadow),
        Side(right.source_system_id, right.entity, None),
        "payload_hash",
        None,
    )
    purge_conn, (got_job, _) = await _open_purge_call(engine, shadow)
    assert got_job == shadow

    async def check() -> None:
        async with transaction(engine, "parity:test") as conn:
            await ParityStore(conn).assert_sides_usable(run)

    try:
        task = asyncio.ensure_future(check())
        assert await _blocked_by(engine, await _pid(purge_conn), task), "did not wait"
    finally:
        await purge_conn.commit()
        await purge_conn.close()
    with pytest.raises(ShadowPurgedError):
        await task


# ---- gate / heartbeat / reclaim (I-C3, #2, #4) ----------------------------------------------------


async def _claimed_job(engine: AsyncEngine, lease_s: float = 300) -> int:
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        await JobStore(conn).enqueue(
            kind="manual",
            source_system_id=feed.source_system_id,
            entity=feed.entity,
            requested_by="test",
        )
    async with transaction(engine, "worker:w1") as conn:
        (job,) = await JobStore(conn).claim("w1", lease_s, 1)
    return job.job_id


async def _set_lease(engine: AsyncEngine, job_id: int, secs: float) -> None:
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET lease_until = now() + make_interval(secs => :s) "
                "WHERE job_id = :j"
            ),
            {"s": secs, "j": job_id},
        )


async def _lease(engine: AsyncEngine, job_id: int) -> tuple[datetime, str, bool]:
    """(lease_until, xmin, lease still valid) as committed (read from a fresh connection)."""
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT lease_until, xmin::text, lease_until > clock_timestamp() "
                    "FROM landing.ingest_job WHERE job_id = :j"
                ),
                {"j": job_id},
            )
        ).one()
    return row[0], row[1], bool(row[2])


async def _gate(store: LandingStore, kind: str, job_id: int) -> str:
    if kind == "page":  # the runner's per-page gate
        return await _verdict(store, job_id, "w1")
    return (await ParityStore(store.conn).job_gate(job_id, "w1"))[0]  # the parity per-unit gate


async def _heartbeat(engine: AsyncEngine, job_id: int, lease_s: float) -> set[int]:
    async with transaction(engine, "worker:w1") as conn:
        return await JobStore(conn).heartbeat("w1", [job_id], lease_s)


async def _reclaim(engine: AsyncEngine) -> list[int]:
    async with transaction(engine, "scheduler") as conn:
        return await JobStore(conn).reclaim_expired()


async def _assert_running_ours(engine: AsyncEngine, job_id: int) -> None:
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT status, lease_owner, attempts FROM landing.ingest_job WHERE job_id = :j"
                ),
                {"j": job_id},
            )
        ).one()
    assert tuple(row) == ("running", "w1", 0)


GATES = ["page", "unit"]


@pytest.mark.parametrize("gate", GATES)
async def test_heartbeat_skips_a_gated_row_and_the_gate_renews_a_due_lease(
    engine: AsyncEngine, quiet_queue: None, gate: str
) -> None:
    """I-C3 (deterministic): while a gate transaction holds the row, a heartbeat from another
    connection skips it (committed lease unchanged) yet reports the job as ours, and a reclaim
    skips it although the committed lease ran out; the end-of-unit renewal (due: the lease was
    short) is committed with the unit."""
    job = await _claimed_job(engine)
    await _set_lease(engine, job, 1)  # lapses during the unit below unless renewed
    pre, _, _ = await _lease(engine, job)
    async with sql_unit_of_work(engine)("worker:w1") as store:
        assert await _gate(store, gate, job) == "continue"
        await asyncio.sleep(1.2)  # the unit's work: the committed lease runs out meanwhile
        assert await _heartbeat(engine, job, 120) == {job}  # busy, still ours: not lost
        during, _, valid = await _lease(engine, job)
        assert (during, valid) == (pre, False)  # heartbeat skipped the row; nothing committed yet
        assert await _reclaim(engine) == []  # the row is locked by a live unit
    post, _, valid = await _lease(engine, job)
    assert post > pre and valid  # renewed at the end of the unit, committed with it
    assert await _reclaim(engine) == []
    await _assert_running_ours(engine, job)


@pytest.mark.parametrize("gate", GATES)
async def test_a_unit_outlasting_the_lease_is_neither_cancelled_nor_reclaimed(
    engine: AsyncEngine, quiet_queue: None, monkeypatch: pytest.MonkeyPatch, gate: str
) -> None:
    """#2 + end-of-unit renewal: a unit that holds the gate's lock longer than ingest_lease_s is
    still ours to the heartbeat (not dropped / cancelled) and skipped by a reclaim while it runs,
    and it commits a valid lease (renewed just before commit), so a reclaim right after the commit
    does not take it either."""
    short = SimpleNamespace(ingest_lease_s=2)
    monkeypatch.setattr(store_module, "get_settings", lambda: short)  # the end-of-unit renewal
    job = await _claimed_job(engine, lease_s=2)
    async with sql_unit_of_work(engine)("worker:w1") as store:
        assert await _gate(store, gate, job) == "continue"
        await asyncio.sleep(2.5)  # longer than the whole lease
        assert await _heartbeat(engine, job, 2) == {job}
        assert await _reclaim(engine) == []
    _, _, valid = await _lease(engine, job)
    assert valid, "the unit committed an expired lease"
    assert await _reclaim(engine) == []
    assert await _heartbeat(engine, job, 2) == {job}
    await _assert_running_ours(engine, job)


@pytest.mark.parametrize("gate", GATES)
async def test_a_gate_writes_nothing_while_the_lease_is_not_due(
    engine: AsyncEngine, quiet_queue: None, gate: str
) -> None:
    """#4: the gate is a locking SELECT and the end-of-unit renewal runs only when half of the lease
    is gone, so a unit on every page / slice / batch writes no row version while the lease is
    fresh."""
    job = await _claimed_job(engine)
    await _set_lease(engine, job, 3600)
    pre, pre_xmin, _ = await _lease(engine, job)
    async with sql_unit_of_work(engine)("worker:w1") as store:
        assert await _gate(store, gate, job) == "continue"
    post, post_xmin, _ = await _lease(engine, job)
    assert (post, post_xmin) == (pre, pre_xmin)


@pytest.mark.parametrize("gate", GATES)
async def test_a_gate_on_a_reclaimed_job_is_lost(
    engine: AsyncEngine, quiet_queue: None, gate: str
) -> None:
    """Fencing unchanged by #4: once the job is reclaimed (another owner / not running), the gate
    returns no row and the verdict is 'lost'; nothing is renewed."""
    job = await _claimed_job(engine)
    await _set_lease(engine, job, -1)
    assert await _reclaim(engine) == [job]
    async with sql_unit_of_work(engine)("worker:w1") as store:
        assert await _gate(store, gate, job) == "lost"
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(
                text("SELECT status, lease_until FROM landing.ingest_job WHERE job_id = :j"),
                {"j": job},
            )
        ).one()
    assert tuple(row) == ("queued", None)


async def test_a_lost_connection_mid_unit_escapes_as_the_driver_error(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """A unit whose connection dies after the gate surfaces the connection error itself (the
    runner classifies it as retryable), never a PendingRollbackError from the unit's own cleanup."""
    job = await _claimed_job(engine)
    with pytest.raises(DBAPIError) as exc:
        async with sql_unit_of_work(engine)("worker:w1") as store:
            assert await _gate(store, "page", job) == "continue"
            pid = await _pid(store.conn)
            async with engine.connect() as killer:
                await killer.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
            await store.conn.execute(text("SELECT 1"))
    assert not isinstance(exc.value, PendingRollbackError)
    assert exc.value.connection_invalidated


async def test_purge_refuses_to_run_outside_read_committed(engine: AsyncEngine) -> None:
    """M5: the purge's re-check needs a fresh snapshot per statement; REPEATABLE READ is refused."""
    feed = await register_feed(engine)
    shadow = await _shadow_job(engine, feed, age_days=50, keys=2)
    async with engine.connect() as raw:
        conn = await raw.execution_options(isolation_level="REPEATABLE READ")
        await apply_session_settings(conn, "scheduler")
        assert (
            await conn.execute(text("SELECT current_setting('transaction_isolation')"))
        ).scalar_one() == "repeatable read"
        with pytest.raises(DBAPIError, match="READ COMMITTED"):
            await conn.execute(_PURGE_BEGIN, {"j": shadow})
        await conn.rollback()
    # A sanity check only: the refusal above is the test; this just shows the rows are untouched.
    assert (
        await _count(
            engine, "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j", j=shadow
        )
        == 2
    )


# ---- a committed lease renewal is reported (LEASE_RENEWED) ----------------------------------------


async def test_a_committed_lease_renewal_is_reported_after_the_commit(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    """Renewal due: the observer is called once, after the commit (the renewed lease is visible to
    another connection) and with an age >= 0."""
    job = await _claimed_job(engine)
    await _set_lease(engine, job, 1)  # due at once (half of the lease is gone)
    pre, _, _ = await _lease(engine, job)
    ages: list[float] = []
    token = store_module.LEASE_RENEWED.set(ages.append)
    try:
        async with sql_unit_of_work(engine)("worker:w1") as store:
            assert await _gate(store, "page", job) == "continue"
            await asyncio.sleep(0.6)
            assert ages == []  # not before the commit
        assert len(ages) == 1 and ages[0] >= 0.0
        assert (await _lease(engine, job))[0] > pre  # committed by the time it was reported
    finally:
        store_module.LEASE_RENEWED.reset(token)


async def test_no_report_when_the_renewal_is_not_due_or_the_unit_fails(
    engine: AsyncEngine, quiet_queue: None
) -> None:
    job = await _claimed_job(engine)
    await _set_lease(engine, job, 3600)  # not due
    ages: list[float] = []
    token = store_module.LEASE_RENEWED.set(ages.append)
    try:
        async with sql_unit_of_work(engine)("worker:w1") as store:
            assert await _gate(store, "page", job) == "continue"
        assert ages == []
        await _set_lease(engine, job, 1)  # due, but the unit raises: rolled back, nothing reported
        with pytest.raises(RuntimeError, match="boom"):
            async with sql_unit_of_work(engine)("worker:w1") as store:
                assert await _gate(store, "page", job) == "continue"
                await asyncio.sleep(0.6)
                raise RuntimeError("boom")
        assert ages == []
    finally:
        store_module.LEASE_RENEWED.reset(token)
