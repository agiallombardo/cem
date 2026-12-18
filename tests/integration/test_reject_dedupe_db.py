"""One open reject per source key and reason (migration 0007) against a real PostgreSQL 17.

A bad item that is re-read on every run leaves ONE open ``landing.rejected_row`` while every batch
still counts it in ``rows_rejected``. The code works with the unique index and without it (code is
deployed before the migration); tests that need a database without the index, or at revision 0006,
build their own.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from alembic import command
from alembic.config import Config
from psycopg.errors import DuplicateTable
from sqlalchemy import create_engine, event, make_url, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from cem.db.transaction import apply_session_settings, transaction
from cem.ingestion import store as store_module
from cem.ingestion.base import Page, SourceRecord, SourceReject
from cem.ingestion.runner import (
    MAX_SOURCE_KEY_LENGTH,
    _clip_key,
    _is_retryable,
    describe_error,
    run_loader,
)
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
    engine: AsyncEngine,
    feed: Feed,
    rejects: list[Reject],
    *,
    backfill: bool = False,
) -> int:
    """Record ``rejects`` in a batch of its own; returns that batch's id."""
    info = await _feed_info(engine, feed)
    async with sql_unit_of_work(engine)("test") as store:
        batch = await store.start_batch(info, "backfill" if backfill else "delta")
        await store.reject(info, batch, rejects, backfill=backfill)
    return batch


async def _second_feed(engine: AsyncEngine, feed: Feed, entity: str) -> Feed:
    """Another entity of the same source system."""
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, "
                "expected_interval, late_after) "
                "VALUES (:s, :e, 'second', 'landing', interval '1 hour', interval '2 hours')"
            ),
            {"s": feed.source_system_id, "e": entity},
        )
    return Feed(feed.code, entity, feed.source_system_id, feed.lands_in)


async def _all_open(engine: AsyncEngine, *feeds: Feed) -> list[tuple[object, ...]]:
    sql = (
        "SELECT source_system_id, entity, source_key, reason, payload FROM landing.rejected_row "
        "WHERE source_system_id = ANY(:s) AND resolved_at IS NULL ORDER BY 1, 2, 3, 4"
    )
    return await _rows(engine, sql, s=sorted({f.source_system_id for f in feeds}))


# ---- a database of its own ---------------------------------------------------------------------


def _admin() -> Any:
    return create_engine(
        os.environ["CEM_TEST_DATABASE_URL"],
        isolation_level="AUTOCOMMIT",
        connect_args={"prepare_threshold": None},
    )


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


async def test_without_the_index_the_code_inserts_as_before_and_overwrites_nothing(
    no_index_engine: AsyncEngine,
) -> None:
    """Code deployed before the migration: no lookup, no refresh, no history overwrite; then 0007."""
    engine = no_index_engine
    url = engine.url.render_as_string(hide_password=False)
    assert await _index_state(engine) is None
    feed = await register_feed(engine)
    # open duplicates with different payloads, as the old code left them
    for n in (1, 2, 3):
        await _reject(engine, feed, [Reject("dup", "r", f'{{"n": {n}}}')])
    before = await _rows(engine, _REJECTS, s=feed.source_system_id)
    for _ in range(4):
        result = await _run(engine, feed, [SourceRecord("ok", {"v": 1}), _bad()])
        assert result.rows_rejected == 1  # type: ignore[attr-defined]
    await _reject(engine, feed, [Reject("dup", "r", '{"n": 9}'), Reject(None, "r", None)])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert rows[:3] == before  # nothing of the older rows was written
    assert len(rows) == 3 + 4 + 2  # every call added its rows, as the code did before this change
    assert await _open_count(engine, feed) == 9
    refused = '{"v": "bad\\u0000value"}'
    await _reject(
        engine, feed, [Reject("f", "r2", refused), Reject("f2", "r2", '{"v": 1}')]
    )  # fallback
    # now the migration: one open row per key and reason, the newest, and the code goes on from there
    await engine.dispose()
    command.upgrade(_config(url), "0007")
    engine2 = create_async_engine(url, connect_args={"prepare_threshold": None})
    try:
        open_rows = await _rows(
            engine2,
            "SELECT source_key, payload FROM landing.rejected_row WHERE source_system_id = :s "
            "AND resolved_at IS NULL AND source_key IN ('dup', 'bad') ORDER BY 1",
            s=feed.source_system_id,
        )
        assert open_rows == [("bad", {"v": 1}), ("dup", {"n": 9})]
        for _ in range(2):
            await _run(engine2, feed, [_bad()])
        assert (
            len(
                await _rows(
                    engine2,
                    "SELECT 1 FROM landing.rejected_row WHERE source_key = 'bad' AND resolved_at IS NULL",
                )
            )
            == 1
        )
    finally:
        await engine2.dispose()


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
        with pytest.raises(DuplicateTable):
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
            await apply_session_settings(
                holder, "test"
            )  # the table's guard wants UTC, from any client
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


# ---- what is one reject: feed, reason, resolved rows, blank keys ---------------------------------


async def test_the_same_key_and_reason_in_another_entity_or_source_is_another_reject(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    other_entity = await _second_feed(engine, feed, "deal")
    other_source = await register_feed(engine)
    for _ in range(2):
        for f in (feed, other_entity, other_source):
            await _reject(engine, f, [Reject("k", "r", '{"v": 1}')])
    rows = await _all_open(engine, feed, other_entity, other_source)
    assert sorted((r[0], r[1]) for r in rows) == sorted(
        [
            (feed.source_system_id, "account"),
            (feed.source_system_id, "deal"),
            (other_source.source_system_id, "account"),
        ]
    )
    # and each is refreshed on its own, not the others
    await _reject(engine, other_entity, [Reject("k", "r", '{"v": 2}')])
    rows = await _all_open(engine, feed, other_entity, other_source)
    assert sorted((r[1], r[4]["v"]) for r in rows if r[0] == feed.source_system_id) == [  # type: ignore[index]
        ("account", 1),
        ("deal", 2),
    ]


async def test_a_new_reason_arriving_later_is_its_own_row_and_leaves_the_first_alone(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("k", "reason a", '{"v": 1}')])
    await _reject(engine, feed, [Reject("k", "reason b", '{"v": 2}')])
    await _reject(engine, feed, [Reject("k", "reason b", '{"v": 3}')])
    rows = await _all_open(engine, feed)
    assert [(r[3], r[4]) for r in rows] == [("reason a", {"v": 1}), ("reason b", {"v": 3})]


async def test_a_resolved_reject_is_left_as_it_was_when_the_item_comes_again(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("k", "r", '{"v": 1}')])
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text("UPDATE landing.rejected_row SET resolved_at = now() WHERE source_system_id = :s"),
            {"s": feed.source_system_id},
        )
    (resolved,) = await _rows(engine, _REJECTS, s=feed.source_system_id)
    await _reject(engine, feed, [Reject("k", "r", '{"v": 2}')])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert rows[0] == resolved  # untouched: payload, batch, rejected_at, resolved_at
    assert [(r[2], r[5] is None) for r in rows[1:]] == [({"v": 2}, True)]


async def test_reopening_a_resolved_reject_while_another_is_open_is_refused(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("k", "r", None)])
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text("UPDATE landing.rejected_row SET resolved_at = now() WHERE source_system_id = :s"),
            {"s": feed.source_system_id},
        )
    await _reject(engine, feed, [Reject("k", "r", None)])
    with pytest.raises(IntegrityError, match=INDEX):
        async with transaction(engine, "test") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.rejected_row SET resolved_at = NULL "
                    "WHERE source_system_id = :s AND resolved_at IS NOT NULL"
                ),
                {"s": feed.source_system_id},
            )


@pytest.mark.parametrize("blank", ["", " ", "  \t\n"])
async def test_a_blank_key_is_no_key_and_every_such_reject_is_recorded(
    engine: AsyncEngine, blank: str
) -> None:
    feed = await register_feed(engine)
    for _ in range(2):
        await _reject(
            engine,
            feed,
            [Reject(blank, "r", '{"v": 1}'), Reject(blank, "r", '{"v": 2}')],
        )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[0] for r in rows] == [None] * 4
    assert sorted(r[2]["v"] for r in rows) == [1, 1, 2, 2]  # type: ignore[index]


async def test_blank_keys_through_the_runner_are_recorded_every_time(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    for _ in range(2):
        result = await _run(
            engine,
            feed,
            [_bad("  ", 1), _bad("   ", 2)],
            rejects=[SourceReject("", "a"), SourceReject(" ", "a")],
        )
        assert result.rows_rejected == 4  # type: ignore[attr-defined]
    assert len(await _rows(engine, _REJECTS, s=feed.source_system_id)) == 8


async def test_a_key_too_long_for_the_index_is_recorded_as_a_row_of_its_own(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    long = "é" * 1100  # 2200 bytes
    for _ in range(2):
        await _reject(engine, feed, [Reject(long, "r", '{"v": 1}')])
    await _reject(engine, feed, [Reject(long, "r", '{"v": 1}'), Reject(long, "r", '{"v": 2}')])
    assert [r[0] for r in await _rows(engine, _REJECTS, s=feed.source_system_id)] == [long] * 4


async def test_an_earlier_storable_payload_is_kept_when_the_last_one_is_refused(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    refused = '{"v": "bad\\u0000value"}'
    await _reject(
        engine,
        feed,
        [Reject("k", "r", '{"v": 1}'), Reject("k", "r", refused), Reject("j", "r", refused)],
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]) for r in rows) == [("j", None), ("k", {"v": 1})]


async def test_a_backfill_adds_what_is_absent_and_never_overwrites_a_newer_payload(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("k", "r", '{"v": "current"}')])
    await _reject(
        engine,
        feed,
        [Reject("k", "r", '{"v": "old"}'), Reject("absent", "r", '{"v": "old"}')],
        backfill=True,
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]["v"]) for r in rows) == [("absent", "old"), ("k", "current")]  # type: ignore[index]
    await _reject(engine, feed, [Reject("absent", "r", '{"v": "new"}')])  # a delta does refresh it
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]["v"]) for r in rows) == [("absent", "new"), ("k", "current")]  # type: ignore[index]


async def test_a_primary_key_collision_is_not_swallowed(no_index_engine: AsyncEngine) -> None:
    """A sequence behind after a restore must fail loudly, never lose a reject ("never silent")."""
    engine = no_index_engine
    command.upgrade(_config(engine.url.render_as_string(hide_password=False)), "0007")
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("a", "r", None), Reject(None, "r", None)])
    for rejects in ([Reject("new", "r", None)], [Reject(None, "r2", None)]):
        async with transaction(
            engine, "test"
        ) as conn:  # a failed insert uses up values: start again
            await conn.execute(
                text("ALTER TABLE landing.rejected_row ALTER COLUMN rejected_row_id RESTART WITH 1")
            )
        with pytest.raises(IntegrityError, match="rejected_row_pkey"):
            await _reject(engine, feed, rejects)


# ---- a role that can only do what the code needs --------------------------------------------------


async def test_a_role_with_select_insert_and_update_on_two_columns_can_record_rejects(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    info = await _feed_info(engine, feed)
    role = f"cem_rej_{uuid.uuid4().hex[:8]}"
    admin = _admin()
    name = make_url(os.environ["CEM_TEST_DATABASE_URL"]).database
    db = engine.url.database
    assert db and name
    with admin.connect() as conn:
        conn.execute(text(f"CREATE ROLE {role} LOGIN PASSWORD 'pw'"))
    try:
        async with transaction(engine, "test") as conn:
            await conn.execute(text(f"GRANT USAGE ON SCHEMA landing TO {role}"))
            await conn.execute(text(f"GRANT SELECT, INSERT ON landing.rejected_row TO {role}"))
            await conn.execute(
                text(f"GRANT UPDATE (payload, load_batch_id) ON landing.rejected_row TO {role}")
            )
            batch = (
                await conn.execute(
                    text(
                        "INSERT INTO landing.load_batch (source_system_id, entity, load_kind) "
                        "VALUES (:s, :e, 'delta') RETURNING load_batch_id"
                    ),
                    {"s": feed.source_system_id, "e": feed.entity},
                )
            ).scalar_one()
        url = engine.url.set(username=role, password="pw")
        limited = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            for payload in ('{"v": 1}', '{"v": 2}', None):  # insert, refresh, no overwrite
                async with transaction(limited, "test") as conn:
                    await LandingStore(conn).reject(
                        info,
                        batch,
                        [Reject("k", "r", payload), Reject(None, "r", None)],
                    )
        finally:
            await limited.dispose()
        rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
        assert sorted((r[0] or "", r[2]) for r in rows) == [
            ("", None),
            ("", None),
            ("", None),
            ("k", {"v": 2}),
        ]
    finally:
        async with transaction(engine, "test") as conn:
            await conn.execute(text(f"REVOKE ALL ON landing.rejected_row FROM {role}"))
            await conn.execute(text(f"REVOKE USAGE ON SCHEMA landing FROM {role}"))
        with admin.connect() as conn:
            conn.execute(text(f"DROP ROLE {role}"))
        admin.dispose()


# ---- two jobs at the same moment, in opposite orders ----------------------------------------------


async def _together(
    engine: AsyncEngine,
    feed: Feed,
    a: list[Reject],
    b: list[Reject],
    kinds: tuple[str, str] = ("delta", "delta"),
) -> None:
    """Two page transactions of one feed (a delta and a delta, or a delta and a backfill) that start
    recording together."""
    info = await _feed_info(engine, feed)
    barrier = asyncio.Barrier(2)

    async def job(items: list[Reject], kind: str) -> None:
        async with sql_unit_of_work(engine)("test") as store:
            batch = await store.start_batch(info, kind)
            await barrier.wait()
            await store.reject(info, batch, items, backfill=kind == "backfill")

    await asyncio.wait_for(asyncio.gather(job(a, kinds[0]), job(b, kinds[1])), 60)


def _both_orders(prefix: str, n: int, pa: str, pb: str) -> tuple[list[Reject], list[Reject]]:
    keys = [f"{prefix}-{i:04d}" for i in range(n)]
    return (
        [Reject(k, "r", pa) for k in keys],
        [Reject(k, "r", pb) for k in reversed(keys)],
    )


async def test_two_jobs_inserting_the_same_new_keys_in_opposite_orders_never_deadlock(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    for round_no in range(6):
        a, b = _both_orders(f"new{round_no}", 400, '{"v": "a"}', '{"v": "b"}')
        await _together(engine, feed, a, b)
    assert await _open_count(engine, feed) == 6 * 400


async def test_two_jobs_refreshing_the_same_open_rows_in_opposite_orders_never_deadlock(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    seed, _ = _both_orders("old", 400, '{"v": 0}', "{}")
    await _reject(engine, feed, seed)
    for _ in range(6):
        a, b = _both_orders("old", 400, '{"v": "a"}', '{"v": "b"}')
        await _together(engine, feed, a, b)
        a, b = _both_orders("old", 400, '{"v": "c"}', '{"v": "d"}')
        await _together(engine, feed, a, b)
    assert await _open_count(engine, feed) == 400


async def test_a_job_in_the_fallback_and_a_job_in_one_batch_never_deadlock(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    refused = '{"v": "bad\\u0000value"}'
    for round_no in range(6):
        a, b = _both_orders(f"fb{round_no}", 400, '{"v": "a"}', '{"v": "b"}')
        a[200] = Reject(a[200].source_key, "r", refused)  # the whole of A is bisected
        if round_no % 2:
            a, b = b, a
        await _together(engine, feed, a, b)
    assert await _open_count(engine, feed) == 6 * 400


async def test_the_newer_payload_of_two_jobs_that_first_reject_a_key_together_wins(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    assert await _race(
        engine,
        feed,
        [Reject("k", "r", '{"v": "old"}')],
        [Reject("k", "r", '{"v": "new"}')],
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[2] for r in rows] == [{"v": "new"}]


async def test_a_missing_payload_of_the_job_that_lost_the_race_does_not_wipe_the_winners(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    assert await _race(engine, feed, [Reject("k", "r", '{"v": "kept"}')], [Reject("k", "r", None)])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[2] for r in rows] == [{"v": "kept"}]


# ---- the migration: groups, blank and oversized keys, NULL payloads, session settings -------------


def _seed_rows(
    feed: Feed, rows: list[tuple[str | None, str, str, str | None, str | None]]
) -> list[dict[str, Any]]:
    return [
        {"s": feed.source_system_id, "e": feed.entity, "k": k, "r": r, "p": p, "at": at, "res": res}
        for k, r, at, p, res in rows
    ]


async def _insert_old(engine: AsyncEngine, params: list[dict[str, Any]]) -> None:
    async with transaction(engine, "test") as conn:
        for one in params:
            await conn.execute(text(_INSERT_OLD), one)


def _migrate_and_read(url: str, sql: str, **params: object) -> list[tuple[object, ...]]:
    async def go() -> list[tuple[object, ...]]:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            return await _rows(engine, sql, **params)
        finally:
            await engine.dispose()

    return asyncio.run(go())


def test_the_migration_groups_by_source_system_and_entity_too() -> None:
    async def seed(url: str) -> tuple[Feed, Feed, Feed]:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            a = await register_feed(engine)
            b = await _second_feed(engine, a, "deal")
            c = await register_feed(engine)
            for f in (a, b, c):  # the same key and reason in three feeds: not duplicates
                await _insert_old(
                    engine, _seed_rows(f, [("k", "r", "2026-01-01T00:00:00Z", '{"n": 1}', None)])
                )
            await _insert_old(  # a real duplicate in the first feed only
                engine, _seed_rows(a, [("k", "r", "2026-01-02T00:00:00Z", '{"n": 2}', None)])
            )
            return a, b, c
        finally:
            await engine.dispose()

    with database("0006") as url:
        a, _b, c = asyncio.run(seed(url))
        command.upgrade(_config(url), "0007")
        rows = _migrate_and_read(
            url,
            "SELECT source_system_id, entity, payload FROM landing.rejected_row "
            "WHERE source_system_id = ANY(:s) AND resolved_at IS NULL ORDER BY 1, 2",
            s=[a.source_system_id, c.source_system_id],
        )
    assert rows == [
        (a.source_system_id, "account", {"n": 2}),
        (a.source_system_id, "deal", {"n": 1}),
        (c.source_system_id, "account", {"n": 1}),
    ]


def test_the_migration_leaves_blank_and_oversized_legacy_keys_alone_and_still_builds() -> None:
    rnd = random.Random(11)  # noqa: S311  (test data)
    huge = "".join(chr(rnd.randrange(0x10000, 0x10FFFF)) for _ in range(700))  # 2800 bytes

    async def seed(url: str) -> Feed:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            old = "2026-01-01T00:00:00Z"
            await _insert_old(
                engine,
                _seed_rows(
                    feed,
                    [(k, "r", old, '{"n": 1}', None) for k in ("", "", " ", " ", huge, huge)]
                    + [("real", "r", old, '{"n": 1}', None), ("real", "r", old, '{"n": 2}', None)],
                ),
            )
            return feed
        finally:
            await engine.dispose()

    with database("0006") as url:
        feed = asyncio.run(seed(url))
        command.upgrade(_config(url), "0007")
        rows = _migrate_and_read(
            url,
            "SELECT source_key, resolved_at IS NULL FROM landing.rejected_row "
            "WHERE source_system_id = :s ORDER BY rejected_row_id",
            s=feed.source_system_id,
        )
        valid = _migrate_and_read(
            url,
            "SELECT indisvalid FROM pg_index WHERE indexrelid = 'landing.rejected_row_open_key_idx'::regclass",
        )
    assert [r[1] for r in rows] == [True] * 6 + [False, True]  # only the older "real" is resolved
    assert valid == [(True,)]


def test_the_migration_copies_the_newest_payload_onto_a_kept_row_that_has_none() -> None:
    async def seed(url: str) -> Feed:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            info = await _feed_info(engine, feed)
            async with sql_unit_of_work(engine)("test") as store:
                b1 = await store.start_batch(info, "delta")
            async with sql_unit_of_work(engine)("test") as store:
                b2 = await store.start_batch(info, "delta")
            rows = [
                ("k", "r", "2026-01-01T00:00:00Z", '{"n": 1}', None),
                ("k", "r", "2026-01-02T00:00:00Z", '{"n": 2}', None),
                ("k", "r", "2026-01-03T00:00:00Z", None, None),  # the newest: no payload
            ]
            params = _seed_rows(feed, rows)
            params[0]["b"], params[1]["b"], params[2]["b"] = b1, b2, None
            async with transaction(engine, "test") as conn:
                for one in params:
                    await conn.execute(
                        text(
                            "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, "
                            "reason, payload, rejected_at, load_batch_id) VALUES (:s, :e, :k, :r, "
                            "CAST(:p AS jsonb), CAST(:at AS timestamptz), :b)"
                        ),
                        {k: v for k, v in one.items() if k != "res"},
                    )
            return feed
        finally:
            await engine.dispose()

    with database("0006") as url:
        feed = asyncio.run(seed(url))
        command.upgrade(_config(url), "0007")
        rows = _migrate_and_read(
            url,
            "SELECT payload, load_batch_id IS NOT NULL, rejected_at, resolved_at IS NULL "
            "FROM landing.rejected_row WHERE source_system_id = :s ORDER BY rejected_row_id",
            s=feed.source_system_id,
        )
    assert [r[0] for r in rows] == [{"n": 1}, {"n": 2}, {"n": 2}]  # the newest row took n=2
    assert [r[3] for r in rows] == [False, False, True]
    assert rows[2][2].isoformat().startswith("2026-01-03")  # its own rejected_at


@pytest.mark.parametrize("how", ["database", "environment"])
def test_the_migration_applies_from_a_session_that_is_not_utc_or_iso(
    how: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with database("0006") as url:
        name = make_url(url).database
        admin = _admin()
        try:
            with admin.connect() as conn:
                if how == "database":
                    conn.execute(
                        text(f"ALTER DATABASE \"{name}\" SET timezone = 'America/New_York'")
                    )
                    conn.execute(text(f"ALTER DATABASE \"{name}\" SET datestyle = 'SQL, MDY'"))
                else:
                    monkeypatch.setenv("PGTZ", "America/New_York")
                    monkeypatch.setenv("PGDATESTYLE", "SQL, MDY")
            command.upgrade(_config(url), "0007")
            monkeypatch.delenv("PGTZ", raising=False)
            monkeypatch.delenv("PGDATESTYLE", raising=False)
            rows = _migrate_and_read(url, "SELECT version_num FROM alembic_version")
        finally:
            admin.dispose()
    assert rows == [("0007",)]


# ---- delta against backfill for real, and a person resolving rejects ------------------------------


async def test_a_delta_and_a_backfill_recording_the_same_keys_in_opposite_orders_never_deadlock(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    seed, _ = _both_orders("bf", 400, '{"v": 0}', "{}")
    await _reject(engine, feed, seed[:200])  # half of the keys exist already
    for _ in range(4):
        a, b = _both_orders("bf", 400, '{"v": "d"}', '{"v": "b"}')
        await _together(engine, feed, a, b, ("delta", "backfill"))
        await _together(engine, feed, b, a, ("backfill", "delta"))
    assert await _open_count(engine, feed) == 400


async def _seed_in_random_order(engine: AsyncEngine, feed: Feed, n: int) -> list[str]:
    keys = [f"key-{i:05d}" for i in range(n)]
    shuffled = random.Random(5).sample(keys, n)  # noqa: S311  (test data)
    async with transaction(engine, "test") as conn:
        for k in shuffled:
            await conn.execute(
                text(
                    "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason, "
                    "payload) VALUES (:s, :e, :k, 'r', '{\"v\": 1}')"
                ),
                {"s": feed.source_system_id, "e": feed.entity, "k": k},
            )
    return keys


async def test_a_resolve_in_progress_does_not_block_an_unchanged_repeat(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    keys = await _seed_in_random_order(engine, feed, 300)
    resolver = await engine.connect()
    await resolver.begin()
    await apply_session_settings(resolver, "person")
    await resolver.execute(
        text("UPDATE landing.rejected_row SET resolved_at = now() WHERE source_system_id = :s"),
        {"s": feed.source_system_id},
    )  # uncommitted: every row is locked
    try:
        same = [Reject(k, "r", '{"v": 1}') for k in keys]
        await asyncio.wait_for(_reject(engine, feed, same), 10)  # would wait for the resolver
        await asyncio.wait_for(_reject(engine, feed, same, backfill=True), 10)
    finally:
        await resolver.commit()
        await resolver.close()
    assert await _open_count(engine, feed) == 0


async def test_a_bulk_resolve_and_an_unchanged_repeat_never_deadlock(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    barrier = asyncio.Barrier(2)  # reusable: it releases each round
    info = await _feed_info(engine, feed)
    for _ in range(5):
        keys = await _seed_in_random_order(engine, feed, 2000)
        same = [Reject(k, "r", '{"v": 1}') for k in keys]

        async def loader(same: list[Reject] = same) -> None:
            async with sql_unit_of_work(engine)("test") as store:
                batch = await store.start_batch(info, "delta")
                await barrier.wait()
                await store.reject(info, batch, same)

        async def resolver() -> None:
            async with transaction(engine, "person") as conn:
                await barrier.wait()
                await conn.execute(
                    text(
                        "UPDATE landing.rejected_row SET resolved_at = now() "
                        "WHERE source_system_id = :s AND resolved_at IS NULL"
                    ),
                    {"s": feed.source_system_id},
                )

        await asyncio.wait_for(asyncio.gather(loader(), resolver()), 60)
        async with transaction(engine, "test") as conn:  # the next round starts afresh
            await conn.execute(
                text("DELETE FROM landing.rejected_row WHERE source_system_id = :s"),
                {"s": feed.source_system_id},
            )


# ---- the payload is chosen in SQL; statement counts ----------------------------------------------


def _count_statements(engine: AsyncEngine) -> list[str]:
    seen: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _log(conn: Any, cursor: Any, statement: str, *rest: Any) -> None:
        seen.append(statement)

    return seen


def _inserts(statements: list[str]) -> int:
    return sum(1 for s in statements if s.lstrip().startswith("INSERT INTO landing.rejected_row"))


async def test_two_thousand_refused_payloads_cost_one_insert_per_slice(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    refused = '{"v": "bad\\u0000value"}'
    statements = _count_statements(engine)
    await _reject(engine, feed, [Reject(f"k{i:04d}", "r", refused) for i in range(2000)])
    assert _inserts(statements) == 2  # two slices of 1000, and no bisecting at all
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert len(rows) == 2000 and {r[2] for r in rows} == {None}


async def test_a_page_of_one_key_with_thousands_of_payloads_is_bounded(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    refused = '{"v": "bad\\u0000value"}'
    payloads = [f'{{"v": {i}}}' for i in range(5000)]
    statements = _count_statements(engine)
    await _reject(
        engine, feed, [Reject("k", "r", p) for p in payloads] + [Reject("k", "r", refused)]
    )
    assert _inserts(statements) == 1 and len(statements) < 12
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[2] for r in rows] == [
        {"v": 4999}
    ]  # the last refused: the latest earlier distinct one
    await _reject(engine, feed, [Reject("j", "r", '{"v": 1}'), Reject("j", "r", refused)] * 2)
    await _reject(
        engine, feed, [Reject("i", "r", refused), Reject("i", "r", refused.replace("bad", "worse"))]
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]) for r in rows) == [("i", None), ("j", {"v": 1}), ("k", {"v": 4999})]


async def test_rows_go_to_the_database_in_slices_of_a_thousand_in_key_order(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    keys = [f"key-{i:05d}" for i in range(2500)]
    statements = _count_statements(engine)
    await _reject(engine, feed, [Reject(k, "r", None) for k in reversed(keys)])
    assert _inserts(statements) == 3
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [r[0] for r in rows] == keys  # ids follow the key order


async def test_json_null_is_no_payload(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("k", "r", '{"v": 1}'), Reject("n", "r", "null")])
    await _reject(engine, feed, [Reject("k", "r", "null"), Reject("k2", "r", " null ")])
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]) for r in rows) == [("k", {"v": 1}), ("k2", None), ("n", None)]
    count = "SELECT count(*) FROM landing.rejected_row WHERE source_system_id = :s AND payload IS NOT NULL"
    assert (await _rows(engine, count, s=feed.source_system_id)) == [
        (1,)
    ]  # SQL NULL, not JSON null


async def test_reasons_with_one_md5_collapse_into_one_reject(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The index cannot tell them apart: a second row of the call would make the upsert touch one row
    twice (SQLSTATE 21000)."""
    monkeypatch.setattr(store_module, "_reason_digest", lambda reason: "same")
    feed = await register_feed(engine)
    await _reject(
        engine,
        feed,
        [Reject("k", "first reason", '{"v": 1}'), Reject("k", "second reason", '{"v": 2}')],
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert [(r[1], r[2]) for r in rows] == [("first reason", {"v": 2})]


# ---- the index may appear or be unusable between and around the checks ---------------------------


async def test_a_migration_committed_between_the_index_check_and_the_insert_keeps_the_newer_payload(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    await _reject(
        engine, feed, [Reject("k", "r", '{"v": "old"}'), Reject("b", "r", '{"v": "old"}')]
    )
    pretend_absent = {"left": 1}  # the check of the next call "saw" no index (the re-check sees it)

    @event.listens_for(engine.sync_engine, "before_cursor_execute", retval=True)
    def _no_index_yet(conn: Any, cursor: Any, statement: str, params: Any, *rest: Any) -> Any:
        if "FROM pg_index i" in statement and pretend_absent["left"]:
            pretend_absent["left"] -= 1
            return "SELECT false", params
        return statement, params

    await _reject(
        engine, feed, [Reject("k", "r", '{"v": "new"}'), Reject("n", "r", '{"v": "new"}')]
    )
    pretend_absent["left"] = 1
    await _reject(
        engine, feed, [Reject("b", "r", '{"v": "older"}'), Reject("m", "r", None)], backfill=True
    )
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted((r[0], r[2]) for r in rows) == [
        ("b", {"v": "old"}),  # a backfill still never overwrites
        ("k", {"v": "new"}),
        ("m", None),
        ("n", {"v": "new"}),
    ]


async def test_an_invalid_index_counts_as_absent(no_index_engine: AsyncEngine) -> None:
    engine = no_index_engine
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                "CREATE UNIQUE INDEX rejected_row_open_key_idx ON landing.rejected_row "
                "(source_system_id, entity, source_key, md5(reason)) WHERE resolved_at IS NULL"
            )
        )
        # one of the two things a failed CREATE INDEX CONCURRENTLY leaves: not valid, not maintained
        # (the other, valid=false but ready, is test_an_invalid_but_enforced_index_is_reported)
        await conn.execute(
            text(
                "UPDATE pg_index SET indisvalid = false, indisready = false "
                "WHERE indexrelid = 'landing.rejected_row_open_key_idx'::regclass"
            )
        )
    for _ in range(2):
        await _reject(engine, feed, [Reject("k", "r", '{"v": 1}')])
    assert len(await _rows(engine, _REJECTS, s=feed.source_system_id)) == 2  # plain inserts


@pytest.mark.parametrize(
    ("revision", "kind"),
    [("0007", "upsert"), ("0007", "backfill"), ("0007", "keyless"), ("0006", "no index")],
)
async def test_a_primary_key_collision_with_one_taken_id_raises_and_stores_nothing(
    revision: str, kind: str
) -> None:
    with database(revision) as url:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            await _reject(engine, feed, [Reject("a", "r", None)])  # takes id 1
            async with transaction(engine, "test") as conn:
                await conn.execute(
                    text(
                        "ALTER TABLE landing.rejected_row "
                        "ALTER COLUMN rejected_row_id RESTART WITH 1"
                    )
                )  # the next id is the taken one
            rejects = [Reject(None if kind == "keyless" else "new", "r", '{"v": 1}')]
            with pytest.raises(IntegrityError, match="rejected_row_pkey"):
                await _reject(engine, feed, rejects, backfill=kind == "backfill")
            assert len(await _rows(engine, _REJECTS, s=feed.source_system_id)) == 1
        finally:
            await engine.dispose()


# ---- what is blank: the same answer in Python and in every locale --------------------------------


def _blank_in_python() -> set[int]:
    return {i for i in range(1, 0x110000) if not 0xD800 <= i <= 0xDFFF and chr(i).strip() == ""}


_BLANK_TEST = (
    "SELECT i FROM generate_series(1, 1114111) i WHERE i NOT BETWEEN 55296 AND 57343 "
    "AND NOT (chr(i) ~ '{}')"
)


def _blank_class() -> str:
    """The bracket expression of the predicate (what the code, the index and the README share)."""
    return store_module.OPEN_KEY_PREDICATE.split("'")[1]


async def test_the_blank_rule_is_python_strip_for_every_code_point(engine: AsyncEngine) -> None:
    rows = await _rows(engine, _BLANK_TEST.format(_blank_class()))
    assert {int(r[0]) for r in rows} == _blank_in_python()  # type: ignore[call-overload]


@pytest.mark.parametrize(
    "locale",
    [
        "LOCALE_PROVIDER libc LC_COLLATE 'C' LC_CTYPE 'C'",
        "LOCALE_PROVIDER icu ICU_LOCALE 'en-US'",
        "LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'",
    ],
)
def test_the_blank_rule_does_not_depend_on_the_database_locale(locale: str) -> None:
    name = f"cem_it_{uuid.uuid4().hex[:12]}_test"
    admin = _admin()
    try:
        with admin.connect() as conn:
            try:
                conn.execute(
                    text(f"CREATE DATABASE \"{name}\" TEMPLATE template0 ENCODING 'UTF8' {locale}")
                )
            except Exception:
                pytest.skip("this server cannot create a database with that locale")
        url = make_url(os.environ["CEM_TEST_DATABASE_URL"]).set(database=name)
        eng = create_engine(url, connect_args={"prepare_threshold": None})
        with eng.connect() as conn:
            found = {int(r[0]) for r in conn.execute(text(_BLANK_TEST.format(_blank_class())))}
        eng.dispose()
        assert found == _blank_in_python()
    finally:
        with admin.connect() as conn:
            conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        admin.dispose()


def test_the_migration_keeps_distinct_rejects_with_any_blank_key_open_in_every_locale() -> None:
    blanks = [chr(c) for c in (0xA0, 0x1C, 0x85, 0x2007, 0x202F, 0x3000)]

    async def seed(url: str) -> Feed:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            old = "2026-01-01T00:00:00Z"
            rows = [(k, "r", old, f'{{"n": {n}}}', None) for k in blanks for n in (1, 2)]
            rows += [
                (chr(0x200B), "r", old, '{"n": 1}', None),
                (chr(0x200B), "r", old, '{"n": 2}', None),
            ]
            await _insert_old(engine, _seed_rows(feed, rows))
            return feed
        finally:
            await engine.dispose()

    with database("0006") as url:
        feed = asyncio.run(seed(url))
        command.upgrade(_config(url), "0007")
        rows = _migrate_and_read(
            url,
            "SELECT source_key, count(*) FILTER (WHERE resolved_at IS NULL) FROM landing.rejected_row "
            "WHERE source_system_id = :s GROUP BY 1",
            s=feed.source_system_id,
        )
    assert {r[0]: r[1] for r in rows} == {**{k: 2 for k in blanks}, chr(0x200B): 1}


# ---- the migration's donor part ------------------------------------------------------------------


def test_the_migration_gives_every_group_its_own_newest_payload_and_batch() -> None:
    """Two feeds of one source, a third source, two keys, two reasons; the newest row of each group
    has no payload (SQL NULL, or JSON null for one reason)."""

    async def seed(url: str) -> list[tuple[Feed, int, int]]:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            a = await register_feed(engine)
            feeds = [a, await _second_feed(engine, a, "deal"), await register_feed(engine)]
            out = []
            for feed in feeds:
                info = await _feed_info(engine, feed)
                async with sql_unit_of_work(engine)("test") as store:
                    old = await store.start_batch(info, "delta")
                async with sql_unit_of_work(engine)("test") as store:
                    mid = await store.start_batch(info, "delta")
                out.append((feed, old, mid))
                async with transaction(engine, "test") as conn:
                    for key in ("k1", "k2"):
                        for reason in ("r1", "r2"):
                            tag = f"{feed.source_system_id}-{feed.entity}-{key}-{reason}"
                            await _insert_with_batch(
                                conn, feed, key, reason, "2026-01-01", f'{{"t": "{tag}-old"}}', old
                            )
                            await _insert_with_batch(
                                conn, feed, key, reason, "2026-01-02", f'{{"t": "{tag}-mid"}}', mid
                            )
                            nothing = "null" if reason == "r2" else None
                            await _insert_with_batch(
                                conn, feed, key, reason, "2026-01-03", nothing, None
                            )
            return out
        finally:
            await engine.dispose()

    with database("0006") as url:
        feeds = asyncio.run(seed(url))
        command.upgrade(_config(url), "0007")
        checked = 0
        for feed, _old, mid in feeds:
            rows = _migrate_and_read(
                url,
                "SELECT source_key, reason, payload, load_batch_id FROM landing.rejected_row "
                "WHERE source_system_id = :s AND entity = :e AND resolved_at IS NULL ORDER BY 1, 2",
                s=feed.source_system_id,
                e=feed.entity,
            )
            assert len(rows) == 4
            for key, reason, payload, batch in rows:
                tag = f"{feed.source_system_id}-{feed.entity}-{key}-{reason}"
                assert payload == {"t": f"{tag}-mid"} and batch == mid  # the newest with a payload
                checked += 1
    assert checked == 12


async def _insert_with_batch(
    conn: Any, feed: Feed, key: str, reason: str, day: str, payload: str | None, batch: int | None
) -> None:
    await conn.execute(
        text(
            "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason, payload, "
            "rejected_at, load_batch_id) VALUES (:s, :e, :k, :r, CAST(:p AS jsonb), "
            "CAST(:at AS timestamptz), :b)"
        ),
        {"s": feed.source_system_id, "e": feed.entity, "k": key, "r": reason, "p": payload,
         "at": day + "T00:00:00Z", "b": batch},
    )  # fmt: skip


# ---- the prefilter is bounded by the page, whatever the statistics ---------------------------------


def _removed_rows(plan: dict[str, Any]) -> int:
    """Rows thrown away by filters in a plan, all loops: what a quadratic join leaves behind."""
    here = 0
    for key in ("Rows Removed by Filter", "Rows Removed by Join Filter"):
        here += int(plan.get(key, 0)) * int(plan.get("Actual Loops", 1))
    return here + sum(_removed_rows(child) for child in plan.get("Plans", []))


@pytest.mark.parametrize("backfill", [False, True])
async def test_the_prefilter_never_compares_the_page_with_every_open_row_of_the_feed(
    engine: AsyncEngine, backfill: bool
) -> None:
    """With no statistics for the feed (autovacuum off, never analyzed) the planner estimates one open
    row. Without the page's keys in the prefilter it joined every new key with every open row of the
    feed (rows removed = rows in the page x open rows): minutes for a page of tens of thousands."""
    feed = await register_feed(engine)
    open_rows, page = 20000, 1000
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text("ALTER TABLE landing.rejected_row SET (autovacuum_enabled = false)")
        )
        await conn.execute(
            text(
                "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason, "
                "payload) SELECT :s, :e, 'open-' || g, 'r', jsonb_build_object('v', 1) "
                "FROM generate_series(1, :n) g"
            ),
            {"s": feed.source_system_id, "e": feed.entity, "n": open_rows},
        )
        statement = store_module._INSERT_REJECTS_KEEP if backfill else store_module._UPSERT_REJECTS
        params = {
            "ssid": feed.source_system_id,
            "entity": feed.entity,
            "batch_id": None,
            "now": datetime.now(UTC),
            "keys": [f"new-{i}" for i in range(page)],
            "reasons": ["r"] * page,
            "payloads": ['{"v": 2}'] * page,
            "earlier": [None] * page,
        }
        raw = (
            await conn.execute(
                text("EXPLAIN (ANALYZE, FORMAT JSON) " + str(statement)),  # the real statement
                params,
            )
        ).scalar_one()
    plan = (raw if isinstance(raw, list) else json.loads(raw))[0]["Plan"]
    assert _removed_rows(plan) < 20 * (open_rows + page), _removed_rows(plan)


# ---- what the prefilter and the bisect must keep -----------------------------------------------------


@pytest.mark.parametrize("backfill", [False, True])
@pytest.mark.parametrize("payload", ['{"v": 1}', None])
async def test_a_second_reason_for_an_open_key_is_recorded_even_with_the_same_or_no_payload(
    engine: AsyncEngine, backfill: bool, payload: str | None
) -> None:
    feed = await register_feed(engine)
    await _reject(engine, feed, [Reject("k", "reason one", '{"v": 1}')])
    await _reject(engine, feed, [Reject("k", "reason two", payload)], backfill=backfill)
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    assert sorted(r[1] for r in rows) == ["reason one", "reason two"]


def _deep_json(depth: int = 50000) -> str:
    return "[" * depth + "1" + "]" * depth  # jsonb refuses it with a stack-depth error (54001)


async def test_payloads_the_database_refuses_by_error_are_isolated_inside_a_slice(
    engine: AsyncEngine,
) -> None:
    feed = await register_feed(engine)
    deep = {200, 201, 777}
    rejects = [
        Reject(f"k{i:04d}", "r", _deep_json() if i in deep else f'{{"v": {i}}}')
        for i in range(1000)
    ]
    rejects.append(
        Reject("k0300", "r", '{"v": "earlier"}')
    )  # a deep last payload, a valid earlier one
    rejects[300] = Reject("k0300", "r", '{"v": "earlier"}')
    rejects.append(Reject("k0300", "r", _deep_json()))
    await _reject(engine, feed, rejects)
    rows = await _rows(engine, _REJECTS, s=feed.source_system_id)
    by_key = {r[0]: r[2] for r in rows}
    assert len(rows) == 1000 == len(by_key)  # every key once
    assert [r[0] for r in rows] == sorted(by_key)  # in key order
    assert all(by_key[f"k{i:04d}"] is None for i in deep)
    assert by_key["k0300"] == {
        "v": "earlier"
    }  # the deep last payload falls back to the earlier one
    assert all(by_key[f"k{i:04d}"] == {"v": i} for i in range(1000) if i not in deep | {300})


async def test_a_first_payload_survives_two_equal_refused_ones(engine: AsyncEngine) -> None:
    feed = await register_feed(engine)
    refused = '{"v": "bad\\u0000value"}'
    await _reject(
        engine,
        feed,
        [Reject("k", "r", '{"v": 1}'), Reject("k", "r", refused), Reject("k", "r", refused)],
    )
    assert [r[2] for r in await _rows(engine, _REJECTS, s=feed.source_system_id)] == [{"v": 1}]


async def test_slices_close_at_a_byte_limit_too(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(store_module, "REJECT_SLICE_BYTES", 100)
    feed = await register_feed(engine)
    statements = _count_statements(engine)
    await _reject(
        engine, feed, [Reject(f"k{i}", "r", '{"v": "' + "x" * 40 + '"}') for i in range(6)]
    )
    assert _inserts(statements) == 3  # two rows of 49 characters per slice
    assert len(await _rows(engine, _REJECTS, s=feed.source_system_id)) == 6


# ---- an index that exists but cannot be used ---------------------------------------------------------


async def test_a_unique_looking_but_not_unique_index_of_the_name_counts_as_absent(
    no_index_engine: AsyncEngine,
) -> None:
    engine = no_index_engine
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        await conn.execute(text(f"CREATE INDEX {INDEX} ON landing.rejected_row (source_key)"))
    for _ in range(2):
        await _reject(engine, feed, [Reject("k", "r", '{"v": 1}')])  # an upsert would raise 42P10
    assert len(await _rows(engine, _REJECTS, s=feed.source_system_id)) == 2


async def test_an_invalid_but_enforced_index_is_reported(no_index_engine: AsyncEngine) -> None:
    """What a CREATE UNIQUE INDEX CONCURRENTLY that failed in its validation phase leaves: invalid,
    still maintained. ON CONFLICT cannot use it, and the plain insert collides with it."""
    engine = no_index_engine
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text(
                f"CREATE UNIQUE INDEX {INDEX} ON landing.rejected_row "
                "(source_system_id, entity, source_key, md5(reason)) WHERE resolved_at IS NULL"
            )
        )
        await conn.execute(
            text(
                "UPDATE pg_index SET indisvalid = false "
                "WHERE indexrelid = 'landing.rejected_row_open_key_idx'::regclass"
            )
        )
    await _reject(engine, feed, [Reject("k", "r", '{"v": 1}')])
    with pytest.raises(store_module.RejectIndexUnusableError, match="DROP INDEX") as caught:
        await _reject(engine, feed, [Reject("k", "r", '{"v": 1}')])
    assert "DROP INDEX" in describe_error(caught.value)  # what the job's last_error shows
    assert "still being built concurrently" in str(caught.value)
    assert _is_retryable(caught.value) is False


# ---- the migration: the kept row is the only one that takes a payload; the old-clip step ----------


def test_the_migration_only_fills_the_kept_row_not_older_rows_without_a_payload() -> None:
    async def seed(url: str) -> Feed:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            rows = [
                ("k", "r", "2026-01-01T00:00:00Z", '{"n": 1}', None),
                (
                    "k",
                    "r",
                    "2026-01-02T00:00:00Z",
                    None,
                    None,
                ),  # older than the kept one, no payload
                ("k", "r", "2026-01-03T00:00:00Z", None, None),  # the kept one
            ]
            await _insert_old(engine, _seed_rows(feed, rows))
            return feed
        finally:
            await engine.dispose()

    with database("0006") as url:
        feed = asyncio.run(seed(url))
        command.upgrade(_config(url), "0007")
        rows = _migrate_and_read(
            url,
            "SELECT payload, resolved_at IS NULL FROM landing.rejected_row "
            "WHERE source_system_id = :s ORDER BY rejected_row_id",
            s=feed.source_system_id,
        )
    assert rows == [({"n": 1}, False), (None, False), ({"n": 1}, True)]


#: Step 6 of the README: old-form clipped keys (511 characters and an ellipsis) that a new-form row replaced.
OLD_CLIP_SETTINGS = (
    "SET LOCAL timezone = 'UTC'; SET LOCAL datestyle = 'ISO, MDY'; SET LOCAL enable_nestloop = off;"
)
OLD_CLIP_RESOLVE = (
    "UPDATE landing.rejected_row SET resolved_at = now() WHERE rejected_row_id IN ("
    "SELECT o.rejected_row_id FROM landing.rejected_row o WHERE o.resolved_at IS NULL "
    "AND char_length(o.source_key) = 512 AND right(o.source_key, 1) = '…' AND EXISTS ("
    "SELECT 1 FROM landing.rejected_row n WHERE n.source_system_id = o.source_system_id "
    "AND n.entity = o.entity AND n.reason = o.reason AND n.resolved_at IS NULL "
    "AND char_length(n.source_key) = 512 AND left(n.source_key, 480) = left(o.source_key, 478) || '…#') "
    'ORDER BY o.source_key COLLATE "C", o.reason COLLATE "C" LIMIT 1000 FOR UPDATE OF o)'
)


def test_the_readme_old_clip_step_resolves_only_replaced_old_form_rows() -> None:
    readme = "".join((Path(REPO_ROOT) / "README.md").read_text(encoding="utf-8").split())
    shown = "BEGIN;" + OLD_CLIP_SETTINGS + OLD_CLIP_RESOLVE + ";COMMIT;"
    assert "".join(shown.split()) in readme  # the block the README shows

    async def scenario(url: str) -> list[tuple[object, ...]]:
        engine = create_async_engine(url, connect_args={"prepare_threshold": None})
        try:
            feed = await register_feed(engine)
            long = "p" * 600
            old_form = long[:511] + "…"
            new_form = _clip_key(long)  # what the runner stores now
            unreplaced_old = "q" * 511 + "…"
            for key in (old_form, unreplaced_old, "Loading…", "Acme holdings…", new_form):
                await _reject(engine, feed, [Reject(key, "r", None)])
            async with transaction(engine, "test") as conn:
                for setting in OLD_CLIP_SETTINGS.rstrip(";").split(";"):
                    await conn.execute(text(setting))
                result = await conn.execute(text(OLD_CLIP_RESOLVE))
                assert result.rowcount == 1
            return await _rows(
                engine,
                "SELECT left(source_key, 8), char_length(source_key), resolved_at IS NULL "
                "FROM landing.rejected_row WHERE source_system_id = :s ORDER BY rejected_row_id",
                s=feed.source_system_id,
            )
        finally:
            await engine.dispose()

    with database("0007") as url:
        rows = asyncio.run(scenario(url))
    # old form replaced: resolved; never re-rejected old form, ordinary keys and the new form: open
    assert [r[2] for r in rows] == [False, True, True, True, True]


def _plan_has_nested_loop(plan: dict[str, Any]) -> bool:
    return plan.get("Node Type") == "Nested Loop" or any(
        _plan_has_nested_loop(child) for child in plan.get("Plans", [])
    )


@pytest.mark.parametrize("analyzed", [False, True])
async def test_the_readme_old_clip_step_is_linear_in_the_open_keys(
    engine: AsyncEngine, analyzed: bool
) -> None:
    """2,000 replaced and 2,000 unreplaced old-form keys among ordinary open rows. Planned with a
    nested loop (what the planner picks from its 0.5 percent guess for the 512-character test, with
    or without statistics) every old-form key meets every 512-character open key: hours at 5,000
    each. The step must plan a hash join and finish in batches: 1000, 1000, 0."""
    feed = await register_feed(engine)
    async with transaction(engine, "test") as conn:
        await conn.execute(
            text("ALTER TABLE landing.rejected_row SET (autovacuum_enabled = false)")
        )
        await conn.execute(
            text(
                "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason) "
                "SELECT :s, :e, 'open-' || g, 'r' FROM generate_series(1, 20000) g"
            ),
            {"s": feed.source_system_id, "e": feed.entity},
        )
        long_key = "lpad(g::text, 8, '0') || repeat('p', 600)"
        for key, last in (  # the old form of 4,000 keys; the new form of the first 2,000
            ("left(" + long_key + ", 511) || '…'", 4000),
            ("left(" + long_key + ", 478) || '…#' || md5(g::text)", 2000),
        ):
            insert = (
                "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, reason) "  # noqa: S608
                "SELECT :s, :e, " + key + ", 'r' FROM generate_series(1, :last) g"
            )
            await conn.execute(
                text(insert), {"s": feed.source_system_id, "e": feed.entity, "last": last}
            )
        if analyzed:
            await conn.execute(text("ANALYZE landing.rejected_row"))
    settings = OLD_CLIP_SETTINGS.rstrip(";").split(";")

    async def run(statement: str) -> Any:
        async with transaction(engine, "test") as conn:
            for setting in settings:
                await conn.execute(text(setting))
            return await conn.execute(text(statement))

    async with transaction(engine, "test") as conn:
        for setting in settings:
            await conn.execute(text(setting))
        raw = (await conn.execute(text("EXPLAIN (FORMAT JSON) " + OLD_CLIP_RESOLVE))).scalar_one()
    plan = (raw if isinstance(raw, list) else json.loads(raw))[0]["Plan"]
    assert not _plan_has_nested_loop(plan), json.dumps(plan)[:3000]
    assert [(await run(OLD_CLIP_RESOLVE)).rowcount for _ in range(3)] == [1000, 1000, 0]
