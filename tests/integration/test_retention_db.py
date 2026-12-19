"""Shadow-record retention (partition drop) and the keep-forever guards against PostgreSQL 17."""

from __future__ import annotations

import asyncio

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction
from cem.ingestion.jobs import JobStore
from cem.ingestion.scheduler import purge_shadow
from cem.ingestion.store import is_systemic_write_error
from tests.integration.conftest import (
    Feed,
    ensure_shadow_partition,
    mark_running,
    register_feed,
)

pytestmark = pytest.mark.integration


async def _shadow_job(engine: AsyncEngine, feed: Feed, *, age_days: int, keys: int) -> int:
    """A finished shadow job ``age_days`` old with ``keys`` shadow_record rows."""
    async with transaction(engine, "test") as conn:
        job_id = (
            await JobStore(conn).enqueue(
                kind="shadow",
                source_system_id=feed.source_system_id,
                entity=feed.entity,
                requested_by="test",
            )
        ).job_id
        await ensure_shadow_partition(conn, job_id)
        await conn.execute(
            text(
                "INSERT INTO landing.shadow_record (job_id, source_key, payload_hash) "
                "SELECT :j, 'k' || g, '\\x00'::bytea FROM generate_series(1, :n) g"
            ),
            {"j": job_id, "n": keys},
        )
        await mark_running(conn, job_id)
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'succeeded', lease_owner = NULL, lease_until = NULL, "
                "finished_at = now() - make_interval(days => :d) WHERE job_id = :j"
            ),
            {"d": age_days, "j": job_id},
        )
    return job_id


async def _count(engine: AsyncEngine, sql: str, **params: object) -> int:
    async with transaction(engine, "test") as conn:
        return int((await conn.execute(text(sql), params)).scalar_one())


async def _stamped(engine: AsyncEngine, job_id: int) -> bool:
    return bool(
        await _count(
            engine,
            "SELECT count(*) FROM landing.ingest_job WHERE job_id = :j AND shadow_purged_at IS NOT NULL",
            j=job_id,
        )
    )


async def _partition_state(engine: AsyncEngine, job_id: int) -> str:
    """'attached' | 'detach_pending' | 'detached' | 'absent', straight from the catalog."""
    name = f"shadow_record_j{job_id}"
    async with transaction(engine, "test") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT CASE WHEN i.inhrelid IS NOT NULL AND i.inhdetachpending THEN 'detach_pending' "
                    "WHEN i.inhrelid IS NOT NULL THEN 'attached' WHEN c.oid IS NOT NULL THEN 'detached' "
                    "ELSE 'absent' END FROM (SELECT 1) one "
                    "LEFT JOIN pg_class c ON c.relname = :n AND c.relnamespace = 'landing'::regnamespace "
                    "LEFT JOIN pg_inherits i ON i.inhrelid = c.oid "
                    "AND i.inhparent = 'landing.shadow_record'::regclass"
                ),
                {"n": name},
            )
        ).one()
    return str(row[0])


async def _begin(
    engine: AsyncEngine, *, keep_days: int = 30, job_id: int | None = None
) -> tuple[int, str, str] | None:
    """Step 1 in its own transaction: (job_id, partition_name, state), or None when nothing is due."""
    async with transaction(engine, "scheduler") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT job_id, partition_name, state FROM landing.shadow_purge_begin("
                    "make_interval(days => :d), :j)"
                ),
                {"d": keep_days, "j": job_id},
            )
        ).first()
    return None if row is None else (int(row[0]), str(row[1]), str(row[2]))


async def _finish(engine: AsyncEngine, job_id: int) -> int:
    async with transaction(engine, "scheduler") as conn:
        return int(
            (
                await conn.execute(text("SELECT landing.shadow_purge_finish(:j)"), {"j": job_id})
            ).scalar_one()
        )


async def _detach(engine: AsyncEngine, job_id: int, mode: str = "CONCURRENTLY") -> None:
    """Step 2, one autocommit statement."""
    auto = engine.execution_options(isolation_level="AUTOCOMMIT")
    async with auto.connect() as conn:
        await conn.execute(
            text(
                f"ALTER TABLE landing.shadow_record DETACH PARTITION landing.shadow_record_j{int(job_id)} {mode}"
            )
        )


async def _purge(engine: AsyncEngine, keep_days: int = 30) -> int:
    """Drive the three steps like the scheduler does; total rows dropped (approximate)."""
    return await purge_shadow(engine, keep_days)


async def _drain(engine: AsyncEngine) -> None:
    """Purge whatever other tests left due, so exact results below are ours alone."""
    await _purge(engine)


async def test_purge_drops_only_old_shadow_partitions_and_stamps_the_job(
    engine: AsyncEngine,
) -> None:
    await _drain(engine)
    feed = await register_feed(engine)
    old = await _shadow_job(engine, feed, age_days=40, keys=5)
    fresh_feed = await register_feed(engine)
    fresh = await _shadow_job(engine, fresh_feed, age_days=1, keys=3)

    assert await _purge(engine) == 5  # reltuples is -1 on a never analyzed table: counted exactly
    count = "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j"
    assert await _count(engine, count, j=old) == 0
    assert await _count(engine, count, j=fresh) == 3
    assert (await _partition_state(engine, old), await _partition_state(engine, fresh)) == (
        "absent",
        "attached",
    )
    assert (await _stamped(engine, old), await _stamped(engine, fresh)) == (True, False)
    assert await _purge(engine) == 0  # nothing left to do: the caller's loop ends


async def test_the_three_steps_in_order_and_what_each_changes(engine: AsyncEngine) -> None:
    await _drain(engine)
    feed = await register_feed(engine)
    job = await _shadow_job(engine, feed, age_days=45, keys=7)
    assert await _begin(engine) == (job, f"shadow_record_j{job}", "attached")
    # begun: the purge is marked started but nothing is dropped or stamped yet
    started = "SELECT count(*) FROM landing.ingest_job WHERE job_id = :j AND shadow_purge_started_at IS NOT NULL"
    assert await _count(engine, started, j=job) == 1
    assert (await _stamped(engine, job), await _partition_state(engine, job)) == (False, "attached")
    with pytest.raises(DBAPIError, match="still attached"):
        await _finish(engine, job)  # step 3 refuses while the partition is attached

    await _detach(engine, job)
    assert await _partition_state(engine, job) == "detached"
    # detached, no longer a partition: its rows are not in the parent any more
    assert (
        await _count(engine, "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j", j=job)
        == 0
    )
    assert await _begin(engine) == (job, f"shadow_record_j{job}", "detached")  # a resume sees it
    assert await _finish(engine, job) == 7
    assert (await _stamped(engine, job), await _partition_state(engine, job)) == (True, "absent")
    assert await _finish(engine, job) == 0  # idempotent
    assert await _begin(engine) is None


async def test_finish_needs_the_purge_to_have_started(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    job = await _shadow_job(engine, feed, age_days=45, keys=1)
    with pytest.raises(DBAPIError, match="was not started"):
        await _finish(engine, job)
    await _purge(engine)  # leave nothing due behind


async def test_a_purge_interrupted_before_detach_or_before_finish_resumes(
    engine: AsyncEngine,
) -> None:
    await _drain(engine)
    feed = await register_feed(engine)
    first = await _shadow_job(engine, feed, age_days=50, keys=2)
    f2 = await register_feed(engine)
    second = await _shadow_job(engine, f2, age_days=45, keys=3)
    # first: begin ran, the process died before the DETACH; second: detached, died before finish
    assert (await _begin(engine, job_id=first))[2] == "attached"  # type: ignore[index]
    assert (await _begin(engine, job_id=second))[2] == "attached"  # type: ignore[index]
    await _detach(engine, second)
    assert await _purge(engine) == 5
    for job in (first, second):
        assert (await _stamped(engine, job), await _partition_state(engine, job)) == (
            True,
            "absent",
        )


async def test_an_interrupted_detach_is_finalized(engine: AsyncEngine) -> None:
    """A DETACH ... CONCURRENTLY cancelled while it waits for an old snapshot leaves the partition
    'detach_pending'; the next purge FINALIZEs it and drops the table."""
    await _drain(engine)
    feed = await register_feed(engine)
    job = await _shadow_job(engine, feed, age_days=50, keys=4)
    assert (await _begin(engine, job_id=job))[2] == "attached"  # type: ignore[index]

    raw = await engine.connect()
    holder = await raw.execution_options(isolation_level="REPEATABLE READ")  # keeps its snapshot
    try:
        await holder.execute(text("SELECT count(*) FROM landing.shadow_record"))
        auto = engine.execution_options(isolation_level="AUTOCOMMIT")
        async with auto.connect() as conn:
            await conn.execute(text("SET statement_timeout = '700ms'"))
            with pytest.raises(DBAPIError, match=r"statement timeout|canceling"):
                await conn.execute(
                    text(
                        f"ALTER TABLE landing.shadow_record DETACH PARTITION "
                        f"landing.shadow_record_j{job} CONCURRENTLY"
                    )
                )
            await conn.execute(text("RESET statement_timeout"))
    finally:
        await holder.rollback()
        await holder.close()
    assert await _partition_state(engine, job) == "detach_pending"
    assert await _begin(engine, job_id=job) == (job, f"shadow_record_j{job}", "detach_pending")
    assert await _purge(engine) == 4  # FINALIZE, then drop
    assert (await _stamped(engine, job), await _partition_state(engine, job)) == (True, "absent")


async def test_purge_moves_from_job_to_job_oldest_first(engine: AsyncEngine) -> None:
    await _drain(engine)
    f1, f2 = await register_feed(engine), await register_feed(engine)
    newer = await _shadow_job(engine, f1, age_days=40, keys=2)
    older = await _shadow_job(engine, f2, age_days=50, keys=2)
    first = await _begin(engine)
    assert first is not None and first[0] == older  # the oldest due job first
    await _detach(engine, older)
    await _finish(engine, older)
    second = await _begin(engine)
    assert second is not None and second[0] == newer
    await _detach(engine, newer)
    await _finish(engine, newer)
    assert await _begin(engine) is None


async def test_purge_helper_walks_every_job(engine: AsyncEngine) -> None:
    await _drain(engine)
    f1 = await register_feed(engine)
    f2 = await register_feed(engine)
    f3 = await register_feed(engine)
    j1 = await _shadow_job(engine, f1, age_days=60, keys=4)
    j2 = await _shadow_job(engine, f2, age_days=55, keys=3)
    j3 = await _shadow_job(engine, f3, age_days=1, keys=2)  # too young
    assert await purge_shadow(engine, 30) == 7
    count = "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j"
    assert [await _count(engine, count, j=j) for j in (j1, j2, j3)] == [0, 0, 2]


async def test_purge_refuses_less_than_thirty_days(engine: AsyncEngine) -> None:
    with pytest.raises(DBAPIError, match="at least 30 days"):
        await _begin(engine, keep_days=29)
    with pytest.raises(DBAPIError, match="at least 30 days"):
        await purge_shadow(engine, 7)


async def test_the_retention_floor_keeps_a_job_finished_29_days_ago(engine: AsyncEngine) -> None:
    await _drain(engine)
    feed = await register_feed(engine)
    job = await _shadow_job(engine, feed, age_days=29, keys=2)
    assert await _begin(engine) is None
    assert await _purge(engine) == 0
    assert await _partition_state(engine, job) == "attached"


async def test_a_running_parity_run_protects_its_shadow_rows_and_purged_shadow_is_refused(
    engine: AsyncEngine,
) -> None:
    left = await register_feed(engine)
    right = await register_feed(engine)
    shadow = await _shadow_job(engine, left, age_days=50, keys=2)
    async with transaction(engine, "test") as conn:
        parity_job = (
            await JobStore(conn).enqueue(
                kind="parity",
                source_system_id=left.source_system_id,
                entity=left.entity,
                requested_by="test",
            )
        ).job_id
        parity_id = (
            await conn.execute(
                text(
                    "INSERT INTO landing.parity_run (job_id, left_source_system_id, left_entity, "
                    "left_shadow_job_id, right_source_system_id, right_entity, compare_mode) "
                    "VALUES (:j, :ls, :le, :sj, :rs, :re, 'payload_hash') RETURNING parity_id"
                ),
                {
                    "j": parity_job,
                    "ls": left.source_system_id,
                    "le": left.entity,
                    "sj": shadow,
                    "rs": right.source_system_id,
                    "re": right.entity,
                },
            )
        ).scalar_one()

    await _purge(engine)
    count = "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j"
    assert await _count(engine, count, j=shadow) == 2  # kept while the run is reading it
    assert await _begin(engine, job_id=shadow) is None  # begin skips a job a running run reads
    assert await _partition_state(engine, shadow) == "attached"

    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "UPDATE landing.parity_run SET status = 'completed', finished_at = now() "
                "WHERE parity_id = :p"
            ),
            {"p": parity_id},
        )
    await _purge(engine)
    assert await _count(engine, count, j=shadow) == 0

    # a new parity run against the purged shadow job is refused
    other = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        pj = (
            await JobStore(conn).enqueue(
                kind="parity",
                source_system_id=other.source_system_id,
                entity=other.entity,
                requested_by="test",
            )
        ).job_id
    with pytest.raises(DBAPIError, match="purged"):
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "INSERT INTO landing.parity_run (job_id, left_source_system_id, left_entity, "
                    "left_shadow_job_id, right_source_system_id, right_entity, compare_mode) "
                    "VALUES (:j, :ls, :le, :sj, :rs, :re, 'payload_hash')"
                ),
                {
                    "j": pj,
                    "ls": left.source_system_id,
                    "le": left.entity,
                    "sj": shadow,
                    "rs": right.source_system_id,
                    "re": right.entity,
                },
            )


@pytest.mark.parametrize("table", ["ingest_job", "ingest_job_batch", "parity_run", "parity_diff"])
async def test_keep_forever_tables_refuse_delete_and_truncate(
    engine: AsyncEngine, table: str
) -> None:
    with pytest.raises(DBAPIError, match="kept forever"):
        async with transaction(engine, "test") as conn:
            await conn.execute(text(f"DELETE FROM landing.{table}"))  # noqa: S608
    with pytest.raises(DBAPIError, match="never truncated"):
        async with transaction(engine, "test") as conn:
            await conn.execute(text(f"TRUNCATE landing.{table} CASCADE"))


# ---- the partition: creation (landing.shadow_partition_ensure) ------------------------------------


async def _new_shadow_job(engine: AsyncEngine, feed: Feed, kind: str = "shadow") -> int:
    async with transaction(engine, "test") as conn:
        return (
            await JobStore(conn).enqueue(
                kind=kind,
                source_system_id=feed.source_system_id,
                entity=feed.entity,
                requested_by="test",
            )
        ).job_id


async def _ensure(engine: AsyncEngine, job_id: int) -> None:
    async with transaction(engine, "test") as conn:
        await ensure_shadow_partition(conn, job_id)


async def test_ensure_creates_an_attached_partition_and_is_idempotent(engine: AsyncEngine) -> None:
    job = await _new_shadow_job(engine, await register_feed(engine))
    assert await _partition_state(engine, job) == "absent"
    await _ensure(engine, job)
    await _ensure(engine, job)  # a second call finds it
    assert await _partition_state(engine, job) == "attached"
    bound = await _count(
        engine,
        "SELECT count(*) FROM pg_class c WHERE c.oid = to_regclass(:n) "
        "AND pg_get_expr(c.relpartbound, c.oid) ~ :b",
        n=f"landing.shadow_record_j{job}",
        b=rf"^FOR VALUES IN \('?{job}'?\)$",
    )
    assert bound == 1
    # rows of this job land in it
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "INSERT INTO landing.shadow_record (job_id, source_key, payload_hash) VALUES (:j, 'a', '\\x00')"
            ),
            {"j": job},
        )
    assert await _count(engine, f"SELECT count(*) FROM landing.shadow_record_j{job}") == 1  # noqa: S608


async def test_ensure_serializes_on_the_job_row_not_an_advisory_lock(engine: AsyncEngine) -> None:
    """N1 (round 2): the ensure holds no advisory lock (the pooler keeps no session state) but the
    job row FOR NO KEY UPDATE, until its transaction ends: a second ensure of the same job waits for
    the first, then finds the partition attached."""
    job = await _new_shadow_job(engine, await register_feed(engine))
    second: asyncio.Task[None]
    async with transaction(engine, "test") as conn:
        await ensure_shadow_partition(conn, job)
        advisory = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()"
                )
            )
        ).scalar_one()
        assert advisory == 0
        with pytest.raises(DBAPIError, match="could not obtain lock"):
            async with transaction(engine, "test") as other:
                await other.execute(
                    text(
                        "SELECT 1 FROM landing.ingest_job WHERE job_id = :j FOR NO KEY UPDATE NOWAIT"
                    ),
                    {"j": job},
                )
        second = asyncio.create_task(_ensure(engine, job))
        await asyncio.sleep(0.5)
        assert not second.done()  # waiting on the job row
    await asyncio.wait_for(second, 10)  # first committed: it finds the partition attached
    assert await _partition_state(engine, job) == "attached"


async def test_a_row_of_a_job_without_a_partition_fails_with_no_constraint_name(
    engine: AsyncEngine,
) -> None:
    job = await _new_shadow_job(engine, await register_feed(engine))
    with pytest.raises(IntegrityError) as exc:
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "INSERT INTO landing.shadow_record (job_id, source_key, payload_hash) VALUES (:j, 'a', '\\x00')"
                ),
                {"j": job},
            )
    assert is_systemic_write_error(exc.value)  # 23514, no constraint name: what the runner stops on


async def test_ensure_refuses_a_job_that_is_not_a_running_shadow_job(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    delta = await _new_shadow_job(engine, feed, kind="manual")
    with pytest.raises(DBAPIError, match="not a running shadow job"):
        await _ensure(engine, delta)
    finished = await _new_shadow_job(engine, await register_feed(engine))
    async with transaction(engine, "test") as conn:
        await mark_running(conn, finished)
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'succeeded', lease_owner = NULL, lease_until = NULL, "
                "finished_at = now() WHERE job_id = :j"
            ),
            {"j": finished},
        )
    with pytest.raises(DBAPIError, match="not a running shadow job"):
        await _ensure(engine, finished)
    with pytest.raises(DBAPIError, match="not a running shadow job"):
        await _ensure(engine, 987_654_321)
    for job in (delta, finished):
        assert await _partition_state(engine, job) == "absent"  # nothing was created


async def test_every_partition_has_the_utc_guard_and_refuses_truncate(engine: AsyncEngine) -> None:
    job = await _new_shadow_job(engine, await register_feed(engine))
    await _ensure(engine, job)
    triggers = await _count(
        engine,
        "SELECT count(*) FROM pg_trigger WHERE tgrelid = to_regclass(:n) "
        "AND tgname IN ('utc_guard', 'refuse_truncate')",
        n=f"landing.shadow_record_j{job}",
    )
    assert triggers == 2
    assert await _count(engine, "SELECT count(*) FROM core.v_missing_utc_guard") == 0
    with pytest.raises(DBAPIError, match="never truncated"):
        async with transaction(engine, "test") as conn:
            await conn.execute(text(f"TRUNCATE landing.shadow_record_j{job}"))
    # a session that is not UTC is refused on the partition itself, like on every table
    with pytest.raises(DBAPIError):
        async with engine.begin() as conn:
            await conn.execute(text("SET LOCAL TimeZone = 'Europe/Berlin'"))
            await conn.execute(
                text(
                    f"INSERT INTO landing.shadow_record_j{job} (job_id, source_key, payload_hash) "  # noqa: S608
                    "VALUES (:j, 'z', '\\x00')"
                ),
                {"j": job},
            )


async def test_ensure_attaches_a_leftover_standalone_table(engine: AsyncEngine) -> None:
    """Idempotence: a standalone table of the right name (an earlier attempt that stopped before the
    ATTACH) is completed and attached, not recreated."""
    job = await _new_shadow_job(engine, await register_feed(engine))
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                f"CREATE TABLE landing.shadow_record_j{job} (LIKE landing.shadow_record INCLUDING DEFAULTS INCLUDING INDEXES)"
            )
        )
    assert await _partition_state(engine, job) == "detached"
    await _ensure(engine, job)
    assert await _partition_state(engine, job) == "attached"


async def test_partitions_of_different_jobs_are_independent(engine: AsyncEngine) -> None:
    """Dropping one job's partition leaves another's rows alone, and shadow_record has no FK to
    ingest_job (partition DDL must not lock the hottest table)."""
    await _drain(engine)
    f1, f2 = await register_feed(engine), await register_feed(engine)
    old = await _shadow_job(engine, f1, age_days=50, keys=3)
    keep = await _shadow_job(engine, f2, age_days=5, keys=4)
    assert await _purge(engine) == 3
    assert (
        await _count(engine, "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j", j=keep)
        == 4
    )
    fks = await _count(
        engine,
        "SELECT count(*) FROM pg_constraint WHERE contype = 'f' "
        "AND conrelid IN (SELECT oid FROM pg_class WHERE relname LIKE 'shadow\\_record%')",
    )
    assert fks == 0
    assert old != keep
