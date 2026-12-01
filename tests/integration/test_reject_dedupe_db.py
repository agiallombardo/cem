"""One open reject per source key and reason (migration 0007) against a real PostgreSQL 17.

A bad item that is re-read on every run leaves ONE open ``landing.rejected_row`` while every batch
still counts it in ``rows_rejected``. The code works with the unique index and without it (code is
deployed before the migration); tests that need a database without the index, or at revision 0006,
build their own.
"""

from __future__ import annotations

import asyncio
import os
import random
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from datetime import datetime

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, make_url, text
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from cem.db.transaction import apply_session_settings, transaction
from cem.ingestion.base import Page, SourceRecord, SourceReject
from cem.ingestion.runner import MAX_SOURCE_KEY_LENGTH, run_loader
from cem.ingestion.store import LandingStore, Reject, sql_unit_of_work
from tests.integration.conftest import (
    REPO_ROOT,
    Feed,
    make_session,
    register_feed,
    scripted_loader,
)
from tests.integration.test_concurrency_db import _blocked_by, _pid
from tests.integration.test_store_db import _feed_info

pytestmark = pytest.mark.integration

INDEX = "rejected_row_open_key_idx"
_NAIVE = datetime(2026, 1, 1)  # a naive datetime: the runner rejects the record


def _bad(key: str = "bad", value: int = 1) -> SourceRecord:
    return SourceRecord(key, {"v": value}, source_updated_at=_NAIVE)


async def _run(
    engine: AsyncEngine, feed: Feed, records: list[SourceRecord], **kw: object
) -> object:
    page = Page(records, rejects=list(kw.get("rejects", [])))  # type: ignore[call-overload]
    return await run_loader(scripted_loader(feed, lambda ctx: page), engine, session=make_session())


async def _rows(engine: AsyncEngine, sql: str, **params: object) -> list[tuple[object, ...]]:
    async with transaction(engine, "test") as conn:
        return [tuple(r) for r in (await conn.execute(text(sql), params)).all()]


_REJECTS = (
    "SELECT source_key, reason, payload, load_batch_id, rejected_at, resolved_at "
    "FROM landing.rejected_row WHERE source_system_id = :s ORDER BY rejected_row_id"
)


async def _open_count(engine: AsyncEngine, feed: Feed) -> int:
    sql = (
        "SELECT count(*) FROM landing.rejected_row "
        "WHERE source_system_id = :s AND resolved_at IS NULL"
    )
    return int((await _rows(engine, sql, s=feed.source_system_id))[0][0])  # type: ignore[call-overload]


async def _reject(
    engine: AsyncEngine, feed: Feed, rejects: list[Reject], batch_id: int | None = None
) -> None:
    info = await _feed_info(engine, feed)
    async with sql_unit_of_work(engine)("test") as store:
        batch = batch_id or await store.start_batch(info, "delta")
        await store.reject(info, batch, rejects)


# ---- a database of its own ---------------------------------------------------------------------


@contextmanager
def database(revision: str) -> Iterator[str]:
    """A throwaway database migrated to ``revision`` (returns its URL); dropped afterwards."""
    admin_url = os.environ["CEM_TEST_DATABASE_URL"]
    name = f"cem_it_{uuid.uuid4().hex[:12]}_test"
    admin = create_engine(
        admin_url, isolation_level="AUTOCOMMIT", connect_args={"prepare_threshold": None}
    )
    with admin.connect() as conn:
        conn.execute(text(f'CREATE DATABASE "{name}"'))
    url = make_url(admin_url).set(database=name).render_as_string(hide_password=False)
    try:
        command.upgrade(_config(url), revision)
        yield url
    finally:
        with admin.connect() as conn:
            conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        admin.dispose()


def _config(url: str) -> Config:
    cfg = Config(os.path.join(REPO_ROOT, "alembic.ini"))
    cfg.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    return cfg


@pytest.fixture
async def no_index_engine() -> AsyncIterator[AsyncEngine]:
    """A database at 0006, without the unique index: a deployment whose code is new and whose
    migration 0007 has not run yet."""
    with database("0006") as url:
        eng = create_async_engine(url, connect_args={"prepare_threshold": None})
        yield eng
        await eng.dispose()


async def _index_state(engine: AsyncEngine) -> tuple[bool, bool] | None:
    rows = await _rows(
        engine,
        "SELECT i.indisunique, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname = :n AND c.relnamespace = 'landing'::regnamespace",
        n=INDEX,
    )
    return (bool(rows[0][0]), bool(rows[0][1])) if rows else None


# ---- through the real runner -------------------------------------------------------------------


async def test_four_runs_over_one_bad_item_leave_one_open_reject(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    results = [await _run(engine, feed, [SourceRecord("ok", {"v": 1}), _bad()]) for _ in range(4)]
    for result in results:
        assert result.status == "succeeded"  # type: ignore[attr-defined]
        assert result.rows_rejected == 1  # type: ignore[attr-defined]
    assert await _open_count(engine, feed) == 1
    assert len(await _rows(engine, _REJECTS, s=feed.source_system_id)) == 1
    counted = await _rows(
        engine,
        "SELECT sum(rows_rejected), count(*) FROM landing.load_batch WHERE source_system_id = :s",
        s=feed.source_system_id,
    )
    assert counted == [(4, 4)]  # every run still counts its refused row
    health = await _rows(
        engine,
        "SELECT open_rejected_rows FROM landing.v_feed_health WHERE source_system = :c",
        c=feed.code,
    )
    assert health == [(1,)]


async def test_a_page_level_reject_repeated_on_every_run_is_one_row(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    for _ in range(3):
        result = await _run(engine, feed, [], rejects=[SourceReject("item-9", "unparseable item")])
        assert result.rows_rejected == 1  # type: ignore[attr-defined]
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [(r[0], r[1], r[2]) for r in rows] == [("item-9", "unparseable item", None)]


async def test_a_resolved_reject_that_comes_again_is_a_new_row(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    await _run(engine, feed, [_bad()])
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text("UPDATE landing.rejected_row SET resolved_at = now() WHERE source_system_id = :s"),
            {"s": feed.source_system_id},
        )
    assert await _open_count(engine, feed) == 0
    await _run(engine, feed, [_bad()])
    await _run(engine, feed, [_bad()])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[5] is None for r in rows] == [False, True]  # the resolved one, one new open one


async def test_a_changed_payload_refreshes_the_open_row_and_the_same_payload_writes_nothing(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    await _run(engine, feed, [_bad(value=1)])
    (first,) = await _rows(engine, _REJECTS, s=feed.source_system_id)
    physical = "SELECT xmin::text, ctid::text FROM landing.rejected_row WHERE source_system_id = :s"
    before = await _rows(engine, physical, s=feed.source_system_id)

    await _run(engine, feed, [_bad(value=1)])  # same payload: not written at all
    assert await _rows(engine, physical, s=feed.source_system_id) == before
    assert await _rows(engine, _REJECTS, s=feed.source_system_id) == [first]

    result = await _run(engine, feed, [_bad(value=2)])  # a different payload: refreshed
    (second,) = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert second[2] == {"v": 2}
    assert second[3] == result.load_batch_id and second[3] != first[3]  # type: ignore[attr-defined]
    assert second[4] == first[4]  # rejected_at stays the first-seen time
    assert second[5] is None
    assert await _rows(engine, physical, s=feed.source_system_id) != before


async def test_different_reasons_for_one_key_stay_apart(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    for _ in range(2):
        await _run(
            engine, feed, [], rejects=[SourceReject("k", "reason a"), SourceReject("k", "reason b")]
        )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[1]) for r in rows) == [("k", "reason a"), ("k", "reason b")]


async def test_rejects_without_a_key_are_always_recorded(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    for _ in range(3):
        await _run(
            engine, feed, [], rejects=[SourceReject(None, "no key"), SourceReject(None, "no key")]
        )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert len(rows) == 6 and {r[0] for r in rows} == {None}


@pytest.mark.parametrize("bad_key", ["nul\x00key", "lone\ud800surrogate"])
async def test_a_key_stored_as_null_is_always_recorded(engine: AsyncEngine, bad_key: str) -> None:
    feed = await register_feed(engine)
    for _ in range(2):
        await _reject(engine, feed, [Reject(bad_key, "bad key", '{"v": 1}')])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[0] for r in rows] == [None, None]


async def test_distinct_overlong_keys_that_share_a_prefix_stay_apart(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    long = "p" * (MAX_SOURCE_KEY_LENGTH + 10)
    for _ in range(2):
        result = await _run(
            engine, feed, [SourceRecord(long + "a", {"v": 1}), SourceRecord(long + "b", {"v": 1})]
        )
        assert result.rows_rejected == 2  # type: ignore[attr-defined]
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert len(rows) == 2
    assert len({r[0] for r in rows}) == 2
    assert all(len(r[0]) <= MAX_SOURCE_KEY_LENGTH for r in rows)  # type: ignore[arg-type]


# ---- one batch, the row-by-row fallback ---------------------------------------------------------


async def test_duplicates_inside_one_batch_collapse_and_the_last_payload_wins(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    await _reject(
        engine,
        feed,
        [
            Reject("k", "r", '{"v": 1}'),
            Reject("other", "r", '{"v": 9}'),
            Reject("k", "r", '{"v": 2}'),
            Reject("k", "r", None),  # a missing payload never replaces the earlier one
            Reject(None, "r", None),
            Reject(None, "r", None),
        ],
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    by_key = sorted((r[0] or "", r[2]) for r in rows)
    assert by_key == [("", None), ("", None), ("k", {"v": 2}), ("other", {"v": 9})]


async def test_the_row_by_row_fallback_has_the_same_rules(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    refused = '{"v": "bad\\u0000value"}'  # jsonb refuses \u0000: the batch insert fails
    batch = [Reject("a", "r", refused), Reject("b", "r", '{"v": 1}'), Reject("b", "r", '{"v": 2}')]
    await _reject(engine, feed, batch)
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]) for r in rows) == [("a", None), ("b", {"v": 2})]
    await _reject(engine, feed, batch)  # again: nothing added, nothing overwritten with NULL
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]) for r in rows) == [("a", None), ("b", {"v": 2})]
    await _reject(engine, feed, [Reject("a", "r", '{"v": 3}'), Reject("b", "r", refused)])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]) for r in rows) == [("a", {"v": 3}), ("b", {"v": 2})]  # NULL kept b


async def test_a_null_payload_keeps_the_stored_one(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("k", "r", '{"v": 1}')])
    await _reject(engine, feed, [Reject("k", "r", None)])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[2] for r in rows] == [{"v": 1}]


async def test_json_key_order_is_not_a_change(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("k", "r", '{"a": 1, "b": 2}')])
    physical = "SELECT xmin::text FROM landing.rejected_row WHERE source_system_id = :s"
    before = await _rows(engine, physical, s=feed.source_system_id)
    await _reject(engine, feed, [Reject("k", "r", '{"b": 2, "a": 1}')])
    assert await _rows(engine, physical, s=feed.source_system_id) == before


# ---- two jobs, opposite order -------------------------------------------------------------------


async def _race(engine: AsyncEngine, feed: Feed, a: list[Reject], b: list[Reject]) -> bool:
    """A records ``a`` and stays uncommitted until B (recording ``b``) is blocked behind it or done.
    Returns whether B really waited for A."""
    info = await _feed_info(engine, feed)
    conn_a = await engine.connect()
    await conn_a.begin()
    await apply_session_settings(conn_a, "test")
    store_a = LandingStore(conn_a)
    await store_a.reject(info, await store_a.start_batch(info, "delta"), a)
    pid = await _pid(conn_a)

    async def second() -> None:
        async with sql_unit_of_work(engine)("test") as store_b:
            await store_b.reject(info, await store_b.start_batch(info, "backfill"), b)

    task = asyncio.ensure_future(second())
    try:
        blocked = await _blocked_by(engine, pid, task)
    finally:
        await conn_a.commit()
        await conn_a.close()
    await asyncio.wait_for(task, 20)
    return blocked


async def test_two_jobs_recording_the_same_new_keys_in_opposite_order_do_not_fail(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    keys = [f"key-{i:03d}" for i in range(60)]
    assert await _race(
        engine,
        feed,
        [Reject(k, "r", '{"v": 1}') for k in keys],
        [Reject(k, "r", '{"v": 1}') for k in reversed(keys)],
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted(r[0] for r in rows) == keys  # type: ignore[type-var]


async def test_two_jobs_refreshing_the_same_open_rows_in_opposite_order_do_not_deadlock(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    keys = [f"key-{i:03d}" for i in range(60)]
    await _reject(engine, feed, [Reject(k, "r", '{"v": 0}') for k in keys])
    assert await _race(
        engine,
        feed,
        [Reject(k, "r", '{"v": 1}') for k in keys],
        [Reject(k, "r", '{"v": 2}') for k in reversed(keys)],
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert len(rows) == 60
    assert {tuple(sorted(r[2].items())) for r in rows} == {(("v", 2),)}  # type: ignore[union-attr]


# ---- the code without the index -----------------------------------------------------------------


async def test_the_code_works_without_the_unique_index(no_index_engine: AsyncEngine) -> None:
    engine = no_index_engine
    assert await _index_state(engine) is None
    feed = await register_feed(engine)
    for _ in range(4):
        result = await _run(engine, feed, [SourceRecord("ok", {"v": 1}), _bad()])
        assert result.rows_rejected == 1  # type: ignore[attr-defined]
    assert await _open_count(engine, feed) == 1
    await _reject(
        engine,
        feed,
        [Reject("k", "r", '{"v": 1}'), Reject("k", "r", '{"v": 2}'), Reject(None, "r", None)],
    )
    await _reject(engine, feed, [Reject("k", "r", '{"v": 3}'), Reject(None, "r", None)])
    rows = await _rows(engine, _REJECTS + "", s=feed.source_system_id)
    assert sorted((r[0] or "", r[2]) for r in rows if r[1] == "r") == [
        ("", None),
        ("", None),
        ("k", {"v": 3}),
    ]
    refused = '{"v": "bad\\u0000value"}'
    await _reject(engine, feed, [Reject("f", "r2", refused), Reject("f2", "r2", '{"v": 1}')])
    await _reject(engine, feed, [Reject("f", "r2", refused), Reject("f2", "r2", '{"v": 1}')])
    assert (
        len([r for r in await _rows(engine, _REJECTS, s=feed.source_system_id) if r[1] == "r2"])
        == 2
    )


async def test_old_code_style_duplicates_on_the_indexed_table_are_refused(
    engine: AsyncEngine,
) -> None:
    """The reason the deploy order is code first: a plain INSERT of an open duplicate now fails."""
    feed = await register_feed(engine)
    sql = (
        "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason) "
        "VALUES (:s, 'account', 'k', 'r')"
    )
    async with transaction(engine, "test") as conn:
        await conn.execute(text(sql), {"s": feed.source_system_id})
    with pytest.raises(Exception, match=INDEX):
        async with transaction(engine, "test") as conn:
            await conn.execute(text(sql), {"s": feed.source_system_id})


# ---- the largest key fits the index -------------------------------------------------------------


async def test_the_largest_key_and_a_long_entity_fit_the_index(engine: AsyncEngine) -> None:
    rnd = random.Random(7)  # noqa: S311  (test data, not a secret)
    key = "".join(chr(rnd.randrange(0x10000, 0x10FFFF)) for _ in range(MAX_SOURCE_KEY_LENGTH))
    assert len(key) == MAX_SOURCE_KEY_LENGTH and len(key.encode()) == 4 * MAX_SOURCE_KEY_LENGTH
    entity = "".join(rnd.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(600))
    feed = await register_feed(engine, entity=entity)
    for _ in range(2):
        await _reject(engine, feed, [Reject(key, "r" * 5000, '{"v": 1}')])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[0] for r in rows] == [key]


# ---- the migration from 0006 --------------------------------------------------------------------

_INSERT_OLD = (
    "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason, payload, "
    "rejected_at, resolved_at) VALUES (:s, :e, :k, :r, CAST(:p AS jsonb), CAST(:at AS timestamptz), "
    "CAST(:res AS timestamptz))"
)


async def _seed_duplicates(engine: AsyncEngine, feed: Feed) -> None:
    def row(
        key: str | None, reason: str, at: str, payload: str, resolved: str | None = None
    ) -> dict:  # type: ignore[type-arg]
        return {
            "s": feed.source_system_id, "e": feed.entity, "k": key, "r": reason, "p": payload,
            "at": at, "res": resolved,
        }  # fmt: skip

    rows = [
        row("dup", "same", "2026-01-01T00:00:00Z", '{"n": 1}'),
        row("dup", "same", "2026-01-03T00:00:00Z", '{"n": 3}'),  # newest by rejected_at: stays
        row("dup", "same", "2026-01-02T00:00:00Z", '{"n": 2}'),
        row("tie", "same", "2026-01-01T00:00:00Z", '{"n": 1}'),
        row("tie", "same", "2026-01-01T00:00:00Z", '{"n": 2}'),  # same time: the higher id stays
        row("dup", "other reason", "2026-01-01T00:00:00Z", '{"n": 1}'),
        row("lonely", "same", "2026-01-01T00:00:00Z", '{"n": 1}'),
        row(None, "same", "2026-01-01T00:00:00Z", '{"n": 1}'),  # no key: never merged
        row(None, "same", "2026-01-01T00:00:00Z", '{"n": 1}'),
        row("done", "same", "2026-01-01T00:00:00Z", '{"n": 1}', "2026-01-05T00:00:00Z"),
        row("done", "same", "2026-01-02T00:00:00Z", '{"n": 2}', "2026-01-05T00:00:00Z"),
        row("done", "same", "2026-01-03T00:00:00Z", '{"n": 3}'),  # one open one after resolved ones
    ]
    async with transaction(engine, "test") as conn:
        for params in rows:
            await conn.execute(text(_INSERT_OLD), params)


def test_the_migration_from_0006_resolves_the_extras_keeps_the_newest_and_deletes_nothing() -> None:
    async def scenario(url: str) -> list[tuple[object, ...]]:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            await _seed_duplicates(engine, feed)
            return await _rows(
                engine,
                "SELECT rejected_row_id, source_key, reason, payload, rejected_at, resolved_at "
                "FROM landing.rejected_row WHERE source_system_id = :s ORDER BY rejected_row_id",
                s=feed.source_system_id,
            )
        finally:
            await engine.dispose()

    async def after(
        url: str, ids: list[int]
    ) -> tuple[list[tuple[object, ...]], tuple[bool, bool] | None, str]:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            rows = await _rows(
                engine,
                "SELECT rejected_row_id, source_key, reason, payload, rejected_at, resolved_at "
                "FROM landing.rejected_row WHERE rejected_row_id = ANY(:ids) ORDER BY rejected_row_id",
                ids=ids,
            )
            version = (await _rows(engine, "SELECT version_num FROM alembic_version"))[0][0]
            return rows, await _index_state(engine), str(version)
        finally:
            await engine.dispose()

    with database("0006") as url:
        assert asyncio.run(_index_of(url)) is None
        old = asyncio.run(scenario(url))
        ids = [int(r[0]) for r in old]  # type: ignore[call-overload]
        command.upgrade(_config(url), "0007")
        new, index, version = asyncio.run(after(url, ids))

    assert version == "0007" and index == (True, True)
    assert len(new) == len(old) == 12  # nothing deleted
    # nothing but resolved_at changed
    assert [r[:5] for r in new] == [r[:5] for r in old]
    open_after = {(r[1], r[2], str(r[3])) for r in new if r[5] is None and r[1] is not None}
    assert open_after == {
        ("dup", "same", "{'n': 3}"),
        ("tie", "same", "{'n': 2}"),
        ("dup", "other reason", "{'n': 1}"),
        ("lonely", "same", "{'n': 1}"),
        ("done", "same", "{'n': 3}"),
    }
    assert sum(1 for r in new if r[1] is None and r[5] is None) == 2  # keyless: all still open
    newly_resolved = [r for o, r in zip(old, new, strict=True) if o[5] is None and r[5] is not None]
    assert len(newly_resolved) == 3  # dup x2, tie x1
    already = [r for o, r in zip(old, new, strict=True) if o[5] is not None]
    assert [r[5] for r in already] == [o[5] for o in old if o[5] is not None]  # kept as they were


async def _index_of(url: str) -> tuple[bool, bool] | None:
    engine = create_async_engine(url, connect_args={"prepare_threshold": None})
    try:
        return await _index_state(engine)
    finally:
        await engine.dispose()


def test_the_migration_cannot_half_apply() -> None:
    """If the index cannot be built the duplicates are NOT resolved: one transaction."""

    async def prepare(url: str) -> list[int]:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            await _seed_duplicates(engine, feed)
            async with transaction(engine, "test") as conn:
                # a different index of the name 0007 wants: the CREATE then fails
                await conn.execute(text(f"CREATE INDEX {INDEX} ON landing.rejected_row (entity)"))
            return [
                int(r[0])  # type: ignore[call-overload]
                for r in await _rows(
                    engine,
                    "SELECT rejected_row_id FROM landing.rejected_row "
                    "WHERE source_system_id = :s AND resolved_at IS NULL",
                    s=feed.source_system_id,
                )
            ]
        finally:
            await engine.dispose()

    async def open_ids(url: str, ids: list[int]) -> tuple[list[int], str]:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            rows = await _rows(
                engine,
                "SELECT rejected_row_id FROM landing.rejected_row "
                "WHERE rejected_row_id = ANY(:ids) AND resolved_at IS NULL",
                ids=ids,
            )
            version = (await _rows(engine, "SELECT version_num FROM alembic_version"))[0][0]
            return sorted(int(r[0]) for r in rows), str(version)  # type: ignore[call-overload]
        finally:
            await engine.dispose()

    with database("0006") as url:
        opened = asyncio.run(prepare(url))
        with pytest.raises((ProgrammingError, Exception), match=INDEX):
            command.upgrade(_config(url), "0007")
        still_open, version = asyncio.run(open_ids(url, opened))
    assert still_open == sorted(opened)  # the UPDATE rolled back with the failed CREATE
    assert version == "0006"


def test_the_migration_gives_up_at_once_when_a_writer_holds_the_table() -> None:
    """lock_timeout bounds the wait for the LOCK TABLE: it fails fast, nothing is applied."""

    async def hold_and_upgrade(url: str) -> str:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            holder = await engine.connect()
            await holder.begin()
            await holder.execute(
                text(
                    "INSERT INTO landing.rejected_row (source_system_id, entity, reason) "
                    "VALUES (:s, 'x', 'held open')"
                ),
                {"s": feed.source_system_id},
            )
            try:
                loop = asyncio.get_running_loop()
                try:
                    await loop.run_in_executor(None, command.upgrade, _config(url), "0007")
                except Exception as exc:
                    return type(exc).__name__ + ": " + str(exc)
                return "upgraded"
            finally:
                await holder.rollback()
                await holder.close()
        finally:
            await engine.dispose()

    with database("0006") as url:
        outcome = asyncio.run(hold_and_upgrade(url))
    assert "lock timeout" in outcome or "LockNotAvailable" in outcome


def test_the_downgrade_is_refused() -> None:
    with database("0007") as url, pytest.raises(NotImplementedError, match="forward-fix only"):
        command.downgrade(_config(url), "0006")
