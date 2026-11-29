"""Shadow-record retention and the keep-forever guards (migration 0002) against PostgreSQL 17."""

from __future__ import annotations

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.db.transaction import transaction
from cem.ingestion.jobs import JobStore
from cem.ingestion.scheduler import purge_shadow
from tests.integration.conftest import Feed, register_feed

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
        await conn.execute(
            text(
                "INSERT INTO landing.shadow_record (job_id, source_key, payload_hash) "
                "SELECT :j, 'k' || g, '\\x00'::bytea FROM generate_series(1, :n) g"
            ),
            {"j": job_id, "n": keys},
        )
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'succeeded', "
                "finished_at = now() - make_interval(days => :d) WHERE job_id = :j"
            ),
            {"d": age_days, "j": job_id},
        )
    return job_id


async def _count(engine: AsyncEngine, sql: str, **params: object) -> int:
    async with transaction(engine, "test") as conn:
        return int((await conn.execute(text(sql), params)).scalar_one())


async def _call(
    engine: AsyncEngine,
    *,
    keep_days: int = 30,
    batch: int = 50000,
    job_id: int | None = None,
    after_key: str | None = None,
) -> tuple[int, int | None, str | None]:
    """One call of ``landing.purge_shadow_records`` in its own transaction: (deleted, job_id, last_key)."""
    async with transaction(engine, "scheduler") as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT deleted, job_id, last_key FROM landing.purge_shadow_records("
                    "make_interval(days => :d), :b, :j, :k)"
                ),
                {"d": keep_days, "b": batch, "j": job_id, "k": after_key},
            )
        ).one()
    return int(row[0]), row[1], row[2]


async def _purge(engine: AsyncEngine, keep_days: int = 30, batch: int = 50000) -> int:
    """Drive the function like the scheduler does; total rows deleted."""
    return await purge_shadow(engine, keep_days, batch)


async def _drain(engine: AsyncEngine) -> None:
    """Purge whatever other tests left due, so exact counts below are ours alone."""
    await _purge(engine)


async def test_purge_deletes_only_old_shadow_rows_and_stamps_the_job(engine: AsyncEngine) -> None:
    await _drain(engine)
    feed = await register_feed(engine)
    old = await _shadow_job(engine, feed, age_days=40, keys=5)
    fresh_feed = await register_feed(engine)
    fresh = await _shadow_job(engine, fresh_feed, age_days=1, keys=3)

    assert await _purge(engine) == 5
    count = "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j"
    assert await _count(engine, count, j=old) == 0
    assert await _count(engine, count, j=fresh) == 3
    stamp = (
        "SELECT count(*) FROM landing.ingest_job WHERE job_id = :j AND shadow_purged_at IS NOT NULL"
    )
    assert await _count(engine, stamp, j=old) == 1
    assert await _count(engine, stamp, j=fresh) == 0
    assert await _purge(engine) == 0  # nothing left to do: the caller's loop ends


async def test_purge_calls_batch_exactly_and_hand_back_the_last_key(engine: AsyncEngine) -> None:
    await _drain(engine)
    feed = await register_feed(engine)
    job = await _shadow_job(engine, feed, age_days=45, keys=7)  # keys k1..k7
    assert await _call(engine, batch=3) == (3, job, "k3")
    assert await _call(engine, batch=3, job_id=job, after_key="k3") == (3, job, "k6")
    count = "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j"
    assert await _count(engine, count, j=job) == 1
    stamp = (
        "SELECT count(*) FROM landing.ingest_job WHERE job_id = :j AND shadow_purged_at IS NOT NULL"
    )
    assert await _count(engine, stamp, j=job) == 0  # not done yet: no stamp
    assert await _call(engine, batch=3, job_id=job, after_key="k6") == (1, job, None)  # done
    assert await _count(engine, count, j=job) == 0
    assert await _count(engine, stamp, j=job) == 1
    assert await _call(engine, batch=3) == (0, None, None)  # nothing due


async def test_a_job_that_is_an_exact_multiple_of_the_batch_ends_in_its_last_call(
    engine: AsyncEngine,
) -> None:
    await _drain(engine)
    feed = await register_feed(engine)
    job = await _shadow_job(engine, feed, age_days=45, keys=6)
    assert await _call(engine, batch=3) == (3, job, "k3")
    # 0005: done is "no key above this batch remains", not "the batch came back short", so the
    # last full batch already finishes (and stamps) the job: no trailing empty call.
    assert await _call(engine, batch=3, job_id=job, after_key="k3") == (3, job, None)
    assert await _call(engine, batch=3) == (0, None, None)
    assert await _purge(engine, batch=3) == 0


async def test_purge_moves_from_job_to_job_oldest_first(engine: AsyncEngine) -> None:
    await _drain(engine)
    f1, f2 = await register_feed(engine), await register_feed(engine)
    newer = await _shadow_job(engine, f1, age_days=40, keys=2)
    older = await _shadow_job(engine, f2, age_days=50, keys=2)
    assert await _call(engine, batch=10) == (2, older, None)  # the oldest due job first
    assert await _call(engine, batch=10) == (2, newer, None)  # job_id NULL: the next due job
    assert await _call(engine, batch=10) == (0, None, None)


async def test_scheduler_purge_helper_walks_every_job_and_batch(engine: AsyncEngine) -> None:
    await _drain(engine)
    f1 = await register_feed(engine)
    f2 = await register_feed(engine)
    f3 = await register_feed(engine)
    j1 = await _shadow_job(engine, f1, age_days=60, keys=4)  # two full batches of 2
    j2 = await _shadow_job(engine, f2, age_days=55, keys=3)  # one full batch and a remainder
    j3 = await _shadow_job(engine, f3, age_days=1, keys=2)  # too young
    assert await purge_shadow(engine, 30, 2) == 7
    count = "SELECT count(*) FROM landing.shadow_record WHERE job_id = :j"
    assert [await _count(engine, count, j=j) for j in (j1, j2, j3)] == [0, 0, 2]


async def test_purge_refuses_less_than_thirty_days_or_an_empty_batch(engine: AsyncEngine) -> None:
    with pytest.raises(DBAPIError, match="at least 30 days"):
        await _call(engine, keep_days=29)
    with pytest.raises(DBAPIError, match="p_batch must be positive"):
        await _call(engine, batch=0)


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
