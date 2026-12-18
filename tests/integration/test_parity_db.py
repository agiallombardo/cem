"""Parity comparison executed in PostgreSQL. Needs CEM_TEST_DATABASE_URL (any database on a PG 17 server).

The module creates its OWN uniquely named database on that server, runs ``alembic upgrade head``
against it and drops it afterwards, so it never touches the shared ``*_test`` database.
"""

from __future__ import annotations

import hashlib
import itertools
import os
import random
import time
import tracemalloc
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, make_url, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from cem.db.transaction import transaction
from cem.ingestion import parity, parity_store
from cem.ingestion.parity import diff_sides
from cem.ingestion.parity_store import ParityStore, Side, run_parity
from cem.ingestion.store import JobRow, LandingStore, sql_unit_of_work
from tests.integration.conftest import mark_running

pytestmark = pytest.mark.integration

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OWNER = "worker-1"


def h(s: str) -> bytes:
    return hashlib.sha256(s.encode()).digest()


@pytest.fixture(scope="module")
def parity_db_url() -> Iterator[str]:
    base = os.environ.get("CEM_TEST_DATABASE_URL")
    if not base:
        pytest.skip("CEM_TEST_DATABASE_URL not set")
    name = f"parity_{uuid.uuid4().hex[:12]}"
    admin = create_engine(
        base, isolation_level="AUTOCOMMIT", connect_args={"prepare_threshold": None}
    )
    with admin.connect() as conn:
        conn.execute(text(f'CREATE DATABASE "{name}"'))
    url = make_url(base).set(database=name).render_as_string(hide_password=False)
    try:
        cfg = Config(os.path.join(REPO_ROOT, "alembic.ini"))
        cfg.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
        command.upgrade(cfg, "head")
        yield url
    finally:
        with admin.connect() as conn:
            conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        admin.dispose()


@pytest.fixture
async def engine(parity_db_url: str) -> AsyncIterator[AsyncEngine]:
    eng = create_async_engine(parity_db_url, connect_args={"prepare_threshold": None})
    yield eng
    await eng.dispose()


class World:
    """Seed helper: source systems, feeds, current landing rows, shadow jobs, parity jobs."""

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self.uow = sql_unit_of_work(engine)

    async def feed(self, code: str = "tix_legacy") -> Side:
        entity = f"ticket_{uuid.uuid4().hex[:8]}"
        async with transaction(self.engine, "test") as conn:
            ssid = (
                await conn.execute(
                    text(
                        "INSERT INTO core.source_system (code, name, domain) VALUES (:c, :c, 'ticketing') "
                        "ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name RETURNING source_system_id"
                    ),
                    {"c": code},
                )
            ).scalar_one()
            await conn.execute(
                text(
                    "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, "
                    "expected_interval, late_after) VALUES (:s, :e, 'test', 'landing', "
                    "interval '1 hour', interval '2 hours')"
                ),
                {"s": ssid, "e": entity},
            )
        return Side(int(ssid), entity)

    async def current(self, feed: Side, rows: dict[str, tuple[bytes, bool]]) -> None:
        keys = list(rows)
        async with transaction(self.engine, "test") as conn:
            await conn.execute(
                text(
                    "INSERT INTO landing.source_record_current (source_system_id, entity, source_key, "
                    "payload_hash, is_deleted, last_received_at) SELECT :s, :e, k, ph, d, now() "
                    "FROM unnest(CAST(:k AS text[]), CAST(:h AS bytea[]), CAST(:d AS boolean[])) "
                    "AS t(k, ph, d)"
                ),
                {
                    "s": feed.source_system_id,
                    "e": feed.entity,
                    "k": keys,
                    "h": [rows[k][0] for k in keys],
                    "d": [rows[k][1] for k in keys],
                },
            )

    async def shadow(
        self,
        feed: Side,
        rows: dict[str, tuple[bytes, bytes | None, bool]] | None = None,
        status: str = "succeeded",
    ) -> Side:
        """A shadow job with ``rows`` = key -> (payload_hash, projection_hash, deleted)."""
        async with transaction(self.engine, "test") as conn:
            job_id = (
                await conn.execute(
                    text(
                        "INSERT INTO landing.ingest_job (kind, source_system_id, entity, status, "
                        "requested_by) VALUES ('shadow', :s, :e, 'queued', 'test') RETURNING job_id"
                    ),
                    {"s": feed.source_system_id, "e": feed.entity},
                )
            ).scalar_one()
            await conn.execute(  # the partition, while the job is still unfinished
                text("SELECT landing.shadow_partition_ensure(:j)"), {"j": job_id}
            )
            if rows:
                keys = list(rows)
                await conn.execute(
                    text(
                        "INSERT INTO landing.shadow_record (job_id, source_key, payload_hash, "
                        "projection_hash, is_deleted) SELECT :j, k, ph, pj, d FROM unnest("
                        "CAST(:k AS text[]), CAST(:h AS bytea[]), CAST(:p AS bytea[]), "
                        "CAST(:d AS boolean[])) AS t(k, ph, pj, d)"
                    ),
                    {
                        "j": job_id,
                        "k": keys,
                        "h": [rows[k][0] for k in keys],
                        "p": [rows[k][1] for k in keys],
                        "d": [rows[k][2] for k in keys],
                    },
                )
            if status == "succeeded":
                await mark_running(conn, int(job_id))
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET status = :st, lease_owner = NULL, lease_until = NULL, "
                    "finished_at = CASE WHEN :st IN ('succeeded','failed','cancelled') THEN now() END "
                    "WHERE job_id = :j"
                ),
                {"j": job_id, "st": status},
            )
        return Side(feed.source_system_id, feed.entity, int(job_id))

    async def parity_job(
        self, left: Side, right: Side, mode: str = "payload_hash", key_map: str | None = None
    ) -> JobRow:
        async with transaction(self.engine, "test") as conn:
            row = (
                await conn.execute(
                    text(
                        "INSERT INTO landing.ingest_job (kind, source_system_id, entity, status, "
                        "requested_by, lease_owner, lease_until, attempts) VALUES ('parity', :s, :e, "
                        "'running', 'test', :o, :u, 1) RETURNING job_id"
                    ),
                    {
                        "s": left.source_system_id,
                        "e": left.entity,
                        "o": OWNER,
                        "u": datetime.now(UTC) + timedelta(hours=1),
                    },
                )
            ).scalar_one()
            await ParityStore(conn).create_run(int(row), left, right, mode, key_map)
        return JobRow(
            job_id=int(row),
            kind="parity",
            source_system_id=left.source_system_id,
            source_system="tix",
            entity=left.entity,
            status="running",
            priority=20,
            requested_by="test",
            start_watermark=None,
            window_from=None,
            window_to=None,
            attempts=1,
            max_attempts=5,
            lease_owner=OWNER,
        )

    async def run_row(self, job: JobRow) -> dict[str, object]:
        async with transaction(self.engine, "test") as conn:
            r = (
                (
                    await conn.execute(
                        text(
                            "SELECT parity_id, status, matched, missing_left, missing_right, differing, "
                            "error, started_at, finished_at FROM landing.parity_run WHERE job_id = :j"
                        ),
                        {"j": job.job_id},
                    )
                )
                .mappings()
                .one()
            )
            return dict(r)

    async def diffs(self, parity_id: object) -> list[tuple[str, str | None, str | None]]:
        async with transaction(self.engine, "test") as conn:
            rows = await conn.execute(
                text(
                    "SELECT diff_kind, left_key, right_key FROM landing.parity_diff "
                    "WHERE parity_id = :p ORDER BY diff_kind, left_key, right_key"
                ),
                {"p": parity_id},
            )
            return [(str(a), b, c) for a, b, c in rows]

    async def job_status(self, job: JobRow) -> str:
        async with transaction(self.engine, "test") as conn:
            return str(
                (
                    await conn.execute(
                        text("SELECT status FROM landing.ingest_job WHERE job_id = :j"),
                        {"j": job.job_id},
                    )
                ).scalar_one()
            )


@pytest.fixture
def world(engine: AsyncEngine) -> World:
    return World(engine)


def counts(row: dict[str, object]) -> tuple[object, ...]:
    return (row["matched"], row["missing_left"], row["missing_right"], row["differing"])


def cur(d: dict[str, bytes], deleted: Iterable[str] = ()) -> dict[str, tuple[bytes, bool]]:
    gone = set(deleted)
    return {k: (v, k in gone) for k, v in d.items()}


async def test_shadow_vs_current_all_four_outcomes(world: World) -> None:
    feed = await world.feed()
    await world.current(
        feed,
        {
            "a": (h("1"), False),  # matches
            "b": (h("2"), False),  # hash differs
            "c": (h("3"), False),  # only on the current side -> missing_right
            "d": (h("4"), True),  # deleted on current: not a key of that side
        },
    )
    shadow = await world.shadow(
        feed,
        {
            "a": (h("1"), None, False),
            "b": (h("2x"), None, False),
            "e": (h("5"), None, False),  # only in the shadow -> missing_left
            "d": (h("4"), None, False),  # current's d is deleted so this one is missing_left too
            "f": (h("6"), None, True),  # deleted in the shadow: ignored
        },
    )
    job = await world.parity_job(Side(feed.source_system_id, feed.entity), shadow)
    result = await run_parity(job, world.uow)
    assert (
        result.status == "succeeded" and result.rows_received == 3 + 4 and result.rows_changed == 1
    )
    row = await world.run_row(job)
    assert row["status"] == "completed" and row["finished_at"] is not None and row["error"] is None
    assert counts(row) == (1, 2, 1, 1)
    assert await world.diffs(row["parity_id"]) == [
        ("hash_differs", "b", "b"),
        ("missing_left", None, "d"),
        ("missing_left", None, "e"),
        ("missing_right", "c", None),
    ]
    assert await world.job_status(job) == "succeeded"


async def test_two_feeds_identity_keys(world: World) -> None:
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({"k1": h("1"), "k2": h("2"), "k3": h("3")}))
    await world.current(new, cur({"k1": h("1"), "k2": h("22"), "k4": h("4")}))
    job = await world.parity_job(legacy, new)
    await run_parity(job, world.uow)
    row = await world.run_row(job)
    assert counts(row) == (1, 1, 1, 1)
    assert await world.diffs(row["parity_id"]) == [
        ("hash_differs", "k2", "k2"),
        ("missing_left", None, "k4"),
        ("missing_right", "k3", None),
    ]


async def test_named_key_map(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    def to_new(key: str) -> str | None:
        return None if key == "LEG-9" else key.replace("LEG-", "N")

    monkeypatch.setitem(parity._KEY_MAPS, "t_legacy_new", to_new)
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(
        legacy,
        cur({"LEG-1": h("1"), "LEG-2": h("2"), "LEG-3": h("3"), "LEG-9": h("9"), "LEG-4": h("4")}),
    )
    await world.current(new, cur({"N1": h("1"), "N2": h("22"), "N3": h("3"), "N7": h("7")}))
    job = await world.parity_job(legacy, new, key_map="t_legacy_new")
    result = await run_parity(job, world.uow)
    assert result.status == "succeeded"
    row = await world.run_row(job)
    assert counts(row) == (
        2,
        1,
        2,
        1,
    )  # LEG-1 and LEG-3 match; N7 missing_left; LEG-9, LEG-4 missing_right
    assert await world.diffs(row["parity_id"]) == [
        ("hash_differs", "LEG-2", "N2"),
        ("missing_left", None, "N7"),
        ("missing_right", "LEG-4", None),
        ("missing_right", "LEG-9", None),
    ]


class Crash(BaseException):
    pass


class Calls:
    n = 0


def hook(
    monkeypatch: pytest.MonkeyPatch, name: str, nth: int | None = None, *, after: bool = False
) -> Calls:
    """Count calls of ``ParityStore.<name>``; with ``nth`` raise Crash on that call (before it runs,
    or after it ran inside its transaction, which then rolls back)."""
    orig = getattr(ParityStore, name)
    calls = Calls()

    async def wrapper(self: ParityStore, *args: Any, **kwargs: Any) -> Any:
        calls.n += 1
        if calls.n == nth and not after:
            raise Crash
        result = await orig(self, *args, **kwargs)
        if calls.n == nth:
            raise Crash
        return result

    monkeypatch.setattr(ParityStore, name, wrapper)
    return calls


def after_tx(
    base: Callable[[str], AbstractAsyncContextManager[LandingStore]],
    action: Callable[[], Awaitable[None]],
    when: Callable[[], bool],
) -> Callable[[str], AbstractAsyncContextManager[LandingStore]]:
    """A unit of work that runs ``action`` once, right after the first transaction for which
    ``when()`` holds (i.e. strictly BETWEEN two units of the run)."""
    state = {"done": False}

    @asynccontextmanager
    async def uow(actor: str) -> AsyncIterator[LandingStore]:
        async with base(actor) as store:
            yield store
        if not state["done"] and when():
            state["done"] = True
            await action()

    return uow


async def slice_rows(world: World, parity_id: object) -> list[dict[str, Any]]:
    async with transaction(world.engine, "test") as conn:
        rows = await conn.execute(
            text(
                "SELECT slice_no, lo_key, hi_key, left_count, right_count, matched, missing_left, "
                "missing_right, differing FROM landing.parity_slice WHERE parity_id = :p "
                "ORDER BY slice_no"
            ),
            {"p": parity_id},
        )
        return [dict(r) for r in rows.mappings()]


async def pair_count(world: World, parity_id: object) -> int:
    async with transaction(world.engine, "test") as conn:
        return int(
            (
                await conn.execute(
                    text("SELECT count(*) FROM landing.parity_pair WHERE parity_id = :p"),
                    {"p": parity_id},
                )
            ).scalar_one()
        )


def expect(
    result: Any,
) -> tuple[tuple[int, int, int, int], list[tuple[str, str | None, str | None]]]:
    return (
        (result.matched, result.missing_left, result.missing_right, result.differing),
        sorted((d.kind, d.left_key, d.right_key) for d in result.diffs),
    )


def to_new(key: str) -> str | None:
    return None if key.endswith("7") else "R" + key[1:]


async def named_world(
    world: World, monkeypatch: pytest.MonkeyPatch, n: int = 120, seed: int = 11
) -> tuple[JobRow, Any]:
    rng = random.Random(seed)  # noqa: S311 - deterministic test data
    left = {f"L{i:04}": h(f"v{i}") for i in range(n) if rng.random() < 0.9}
    right = {
        f"R{i:04}": (h(f"v{i}") if rng.random() < 0.8 else h(f"v{i}!"))
        for i in range(n)
        if rng.random() < 0.9
    }
    monkeypatch.setitem(parity._KEY_MAPS, "t_named", to_new)
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur(left))
    await world.current(new, cur(right))
    expected = diff_sides(left, right, to_new)
    assert expected.missing_left and expected.missing_right and expected.differing
    return await world.parity_job(legacy, new, key_map="t_named"), expected


async def assert_run_equals(world: World, job: JobRow, expected: Any) -> dict[str, object]:
    row = await world.run_row(job)
    want_counts, want_diffs = expect(expected)
    assert counts(row) == want_counts
    assert sorted(await world.diffs(row["parity_id"])) == want_diffs
    return row


async def test_named_key_map_in_slices_matches_the_oracle(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job, expected = await named_world(world, monkeypatch)
    result = await run_parity(job, world.uow, slice_keys=13, key_batch=7)
    assert result.status == "succeeded", result.error
    row = await assert_run_equals(world, job, expected)
    slices = await slice_rows(world, row["parity_id"])
    assert len([s for s in slices if s["slice_no"] < parity_store.RIGHT_FAMILY]) > 3
    assert len([s for s in slices if s["slice_no"] >= parity_store.RIGHT_FAMILY]) > 3
    assert sum(s["matched"] for s in slices) == row["matched"]  # totals are slice sums
    assert await pair_count(world, row["parity_id"]) == 0  # scratch removed after completion
    assert await world.job_status(job) == "succeeded"


async def test_named_not_one_to_one_fails_clearly_and_value_free(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(parity._KEY_MAPS, "t_collide", lambda k: "R000")
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({f"SECRET-{i:03}": h(str(i)) for i in range(25)}))
    await world.current(new, cur({"R000": h("0")}))
    job = await world.parity_job(legacy, new, key_map="t_collide")
    result = await run_parity(job, world.uow, key_batch=4)
    assert result.status == "failed" and not result.retryable
    row = await world.run_row(job)
    assert row["status"] == "failed"
    assert row["error"] == "ParityFailure: key map is not one-to-one"
    assert "SECRET" not in str(row["error"]) and "R000" not in str(row["error"])
    assert await world.job_status(job) == "failed"
    assert await pair_count(world, row["parity_id"]) == 0


async def test_named_collision_on_a_right_key_absent_from_the_right_is_refused_like_diff_sides(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(parity._KEY_MAPS, "t_collide_absent", lambda k: "ABSENT")
    with pytest.raises(ValueError, match="not one-to-one"):  # the in-memory oracle agrees
        diff_sides({"K-0": h("0"), "K-1": h("1")}, {"R000": h("0")}, lambda k: "ABSENT")
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({f"K-{i:03}": h(str(i)) for i in range(6)}))
    await world.current(new, cur({"R000": h("0")}))
    job = await world.parity_job(legacy, new, key_map="t_collide_absent")
    result = await run_parity(job, world.uow, key_batch=4)
    assert result.status == "failed" and not result.retryable
    row = await world.run_row(job)
    assert row["error"] == "ParityFailure: key map is not one-to-one"


async def test_a_failed_parity_run_ends_the_job_through_jobstore_fail_and_costs_an_attempt(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(parity._KEY_MAPS, "t_collide2", lambda k: "R000")
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({f"K-{i:03}": h(str(i)) for i in range(10)}))
    await world.current(new, cur({"R000": h("0")}))
    job = await world.parity_job(legacy, new, key_map="t_collide2")  # inserted with attempts = 1
    result = await run_parity(job, world.uow, key_batch=4)
    assert result.status == "failed"
    async with transaction(world.engine, "test") as conn:
        row = (
            (
                await conn.execute(
                    text(
                        "SELECT status, attempts, lease_owner, finished_at, last_error, "
                        "finished_at <= clock_timestamp() AS from_db_clock "
                        "FROM landing.ingest_job WHERE job_id = :j"
                    ),
                    {"j": job.job_id},
                )
            )
            .mappings()
            .one()
        )
    assert (row["status"], row["attempts"], row["lease_owner"]) == ("failed", 2, None)
    assert row["finished_at"] is not None and row["last_error"] and row["from_db_clock"]


async def test_failure_text_never_quotes_keys_or_values(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom(key: str) -> str:
        raise ValueError(f"cannot map {key}")

    monkeypatch.setitem(parity._KEY_MAPS, "t_boom", boom)
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({"TOPSECRET-1": h("1")}))
    job = await world.parity_job(legacy, new, key_map="t_boom")
    await run_parity(job, world.uow)
    row = await world.run_row(job)
    assert row["error"] == "ParityFailure: the key map function raised ValueError"


@pytest.mark.parametrize("bad", ["a\x00b", "x" * 513, "   ", "lone\ud800surrogate"])
async def test_a_key_map_returning_an_invalid_right_key_is_a_fixed_parity_failure(
    world: World, monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    """The mapped right key gets prepare_row's rules (NUL, UTF-8, length, not blank): a clean
    ParityFailure with fixed text, never a database error that could quote the value."""
    monkeypatch.setitem(parity._KEY_MAPS, "t_badkey", lambda key: bad)
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({"TOPSECRET-1": h("1")}))
    job = await world.parity_job(legacy, new, key_map="t_badkey")
    await run_parity(job, world.uow)
    row = await world.run_row(job)
    assert row["error"] == "ParityFailure: the key map function returned an invalid key"
    assert "TOPSECRET" not in str(row["error"])


async def test_named_resume_after_crash_between_batches(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job, expected = await named_world(world, monkeypatch)
    calls = hook(monkeypatch, "load_pair_batch", 3, after=True)
    with pytest.raises(Crash):
        await run_parity(job, world.uow, slice_keys=20, key_batch=10)
    parity_id = (await world.run_row(job))["parity_id"]
    assert (await world.run_row(job))["status"] == "running"  # a crash closes nothing
    assert await world.job_status(job) == "running"
    assert await pair_count(world, parity_id) == 20  # batches 1 and 2 committed, 3 rolled back
    assert calls.n == 3
    monkeypatch.undo()
    monkeypatch.setitem(parity._KEY_MAPS, "t_named", to_new)
    loads = hook(monkeypatch, "load_pair_batch")
    result = await run_parity(job, world.uow, slice_keys=20, key_batch=10)
    assert result.status == "succeeded", result.error
    assert loads.n >= 1
    await assert_run_equals(world, job, expected)
    assert loads.n < 12  # continued after the last loaded key: did not reload batches 1 and 2


async def test_named_resume_after_the_unlogged_pairs_were_emptied(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job, expected = await named_world(world, monkeypatch)
    hook(monkeypatch, "load_pair_batch", 3, after=True)
    with pytest.raises(Crash):
        await run_parity(job, world.uow, slice_keys=20, key_batch=10)
    parity_id = (await world.run_row(job))["parity_id"]
    async with transaction(
        world.engine, "crash"
    ) as conn:  # an UNLOGGED table is empty after a crash
        await conn.execute(text("DELETE FROM landing.parity_pair"))
    monkeypatch.undo()
    monkeypatch.setitem(parity._KEY_MAPS, "t_named", to_new)
    result = await run_parity(job, world.uow, slice_keys=20, key_batch=10)
    assert result.status == "succeeded", result.error
    await assert_run_equals(world, job, expected)
    assert await pair_count(world, parity_id) == 0


async def test_named_resume_mid_slices_after_pairs_lost_skips_done_slices(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job, expected = await named_world(world, monkeypatch)
    hook(monkeypatch, "compare_left_slice", 3)  # crash before the 3rd left slice runs
    with pytest.raises(Crash):
        await run_parity(job, world.uow, slice_keys=20, key_batch=10)
    parity_id = (await world.run_row(job))["parity_id"]
    done = await slice_rows(world, parity_id)
    assert len(done) == 2
    async with transaction(world.engine, "crash") as conn:
        await conn.execute(text("DELETE FROM landing.parity_pair"))
    monkeypatch.undo()
    monkeypatch.setitem(parity._KEY_MAPS, "t_named", to_new)
    result = await run_parity(job, world.uow, slice_keys=20, key_batch=10)
    assert result.status == "succeeded", result.error
    await assert_run_equals(world, job, expected)
    slices = await slice_rows(world, parity_id)
    assert slices[:2] == done  # the committed slices were not redone
    left = [s for s in slices if s["slice_no"] < parity_store.RIGHT_FAMILY]
    spans = sorted((s["lo_key"] or "", s["hi_key"] or "\U0010ffff") for s in left)
    assert all(
        a[1] == b[0] for a, b in itertools.pairwise(spans)
    )  # a partition: no gap, no overlap


async def _crash_after_three_load_batches(
    world: World, monkeypatch: pytest.MonkeyPatch, **kwargs: Any
) -> tuple[JobRow, Any, Any]:
    """A named run that loaded 20 pairs (two batches of 10) and crashed in the third; the key map
    is registered again for the resume. Returns the job, the oracle result and the parity id."""
    job, expected = await named_world(world, monkeypatch, **kwargs)
    hook(monkeypatch, "load_pair_batch", 3, after=True)
    with pytest.raises(Crash):
        await run_parity(job, world.uow, slice_keys=7, key_batch=10)
    parity_id = (await world.run_row(job))["parity_id"]
    assert await pair_count(world, parity_id) == 20
    monkeypatch.undo()
    monkeypatch.setitem(parity._KEY_MAPS, "t_named", to_new)
    return job, expected, parity_id


async def _left_keys(world: World, job: JobRow) -> list[str]:
    async with transaction(world.engine, "test") as conn:
        rows = await conn.execute(
            text(
                "SELECT source_key FROM landing.source_record_current WHERE source_system_id = :s "
                'AND entity = :e AND NOT is_deleted ORDER BY source_key COLLATE "C"'
            ),
            {"s": job.source_system_id, "e": job.entity},
        )
        return [r[0] for r in rows]


async def test_named_resume_verifies_the_pairs_range_by_range_in_gated_transactions(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job, expected, _ = await _crash_after_three_load_batches(world, monkeypatch)
    gates = hook(monkeypatch, "job_gate")
    seen: dict[str, int] = {}
    orig = ParityStore.load_pair_batch

    async def spy(self: ParityStore, *args: Any, **kwargs: Any) -> Any:
        seen.setdefault("gates", gates.n)
        return await orig(self, *args, **kwargs)

    monkeypatch.setattr(ParityStore, "load_pair_batch", spy)
    result = await run_parity(job, world.uow, slice_keys=7, key_batch=10)
    assert result.status == "succeeded", result.error
    await assert_run_equals(world, job, expected)
    # Before the first new batch: the run's own opening gate, one gate per verified key range (the
    # 20 loaded keys are four ranges: 6 + 6 + 6 + 2) and the load batch's own gate.
    assert seen["gates"] == 1 + 4 + 1, seen


async def test_a_cancel_during_the_resume_verification_is_honoured_before_any_load(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job, _, parity_id = await _crash_after_three_load_batches(world, monkeypatch)
    loads = hook(monkeypatch, "load_pair_batch")
    verified = hook(monkeypatch, "pairs_cover_left")

    async def cancel() -> None:
        async with transaction(world.engine, "api") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET control_request = 'cancel', "
                    "control_requested_by = 'app/jane' WHERE job_id = :j"
                ),
                {"j": job.job_id},
            )

    # right after the FIRST verified range commits: the next range's gate must honour the cancel
    uow = after_tx(world.uow, cancel, lambda: verified.n == 1)
    result = await run_parity(job, uow, slice_keys=7, key_batch=10)
    assert result.status == "cancelled"
    assert verified.n == 1  # no second range was verified
    assert loads.n == 0  # nothing was loaded after the request
    row = await world.run_row(job)
    assert row["error"] == "cancelled by operator"
    assert await world.job_status(job) == "cancelled"
    assert await pair_count(world, parity_id) == 0


@pytest.mark.parametrize("variant", ["different_ranges", "same_range", "insert_and_delete"])
async def test_named_resume_finds_pairs_lost_in_the_middle_even_when_the_counts_agree(
    world: World, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    job, _, parity_id = await _crash_after_three_load_batches(world, monkeypatch)
    keys = await _left_keys(world, job)
    # ranges of the verification are 6 keys wide here: keys[3] and keys[4] share one, keys[10] not
    lost_pair, vanished, inserted = {
        "different_ranges": (keys[3], keys[10], None),
        "same_range": (keys[3], keys[4], None),
        "insert_and_delete": (None, keys[3], keys[3] + "x"),  # a live insert and delete
    }[variant]
    async with transaction(world.engine, "crash") as conn:
        if lost_pair is not None:  # the pair of one key is gone ...
            await conn.execute(
                text("DELETE FROM landing.parity_pair WHERE parity_id = :p AND left_key = :k"),
                {"p": parity_id, "k": lost_pair},
            )
        await conn.execute(  # ... and another key left the source: the counts still agree
            text(
                "UPDATE landing.source_record_current SET is_deleted = true "
                "WHERE source_system_id = :s AND entity = :e AND source_key = :k"
            ),
            {"s": job.source_system_id, "e": job.entity, "k": vanished},
        )
        if inserted is not None:  # a new key appeared right next to it, with no pair
            await conn.execute(
                text(
                    "INSERT INTO landing.source_record_current (source_system_id, entity, "
                    "source_key, payload_hash, is_deleted, last_received_at) "
                    "SELECT source_system_id, entity, :n, payload_hash, false, now() "
                    "FROM landing.source_record_current WHERE source_system_id = :s "
                    "AND entity = :e AND source_key = :k"
                ),
                {"s": job.source_system_id, "e": job.entity, "k": vanished, "n": inserted},
            )
    now_keys = await _left_keys(world, job)
    async with transaction(world.engine, "test") as conn:
        pair_total = (
            await conn.execute(
                text("SELECT count(*) FROM landing.parity_pair WHERE parity_id = :p"),
                {"p": parity_id},
            )
        ).scalar_one()
    # the premise: the whole run's count agrees (and in same_range / insert_and_delete so does the
    # count of the one range holding both keys: only the key sets catch those two)
    assert pair_total == len([k for k in now_keys if k <= keys[19]])
    loads = hook(monkeypatch, "load_pair_batch")
    result = await run_parity(job, world.uow, slice_keys=7, key_batch=10)
    assert result.status == "succeeded", result.error

    # the oracle on what the two sides hold now
    async def side(feed_job_side: Side) -> dict[str, bytes]:
        async with transaction(world.engine, "test") as conn:
            rows = await conn.execute(
                text(
                    "SELECT source_key, payload_hash FROM landing.source_record_current "
                    "WHERE source_system_id = :s AND entity = :e AND NOT is_deleted"
                ),
                {"s": feed_job_side.source_system_id, "e": feed_job_side.entity},
            )
            return {r[0]: r[1] for r in rows}

    async with transaction(world.engine, "test") as conn:
        run = (
            await conn.execute(
                text(
                    "SELECT right_source_system_id, right_entity FROM landing.parity_run "
                    "WHERE parity_id = :p"
                ),
                {"p": parity_id},
            )
        ).one()
    now_left = await side(Side(job.source_system_id, job.entity))
    now_right = await side(Side(int(run[0]), str(run[1])))
    assert vanished not in now_left and len(now_left) == len(keys) - (inserted is None)
    await assert_run_equals(world, job, diff_sides(now_left, now_right, to_new))
    assert loads.n == -(-len(now_left) // 10)  # every key was loaded again, from the start


async def test_the_pairs_are_analysed_before_a_resume_verifies_them_not_on_a_fresh_start(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    # without statistics the verification's bound probes plan a bitmap scan and an external sort
    # of every remaining pair (quadratic over a big run)
    job, _, _ = await _crash_after_three_load_batches(world, monkeypatch)
    events: list[str] = []
    for name, tag in (
        ("analyze_pairs", "analyze"),
        ("pairs_cover_left", "verify"),
        ("load_pair_batch", "load"),
    ):
        orig = getattr(ParityStore, name)

        async def spy(self: ParityStore, *a: Any, _o: Any = orig, _t: str = tag, **k: Any) -> Any:
            events.append(_t)
            return await _o(self, *a, **k)

        monkeypatch.setattr(ParityStore, name, spy)
    result = await run_parity(job, world.uow, slice_keys=7, key_batch=10)
    assert result.status == "succeeded", result.error
    assert events[0] == "analyze" and events.index("analyze") < events.index("verify")
    # a fresh start loads first and analyses afterwards (once, as before)
    events.clear()
    job2, _ = await named_world(world, monkeypatch)
    result = await run_parity(job2, world.uow, slice_keys=7, key_batch=10)
    assert result.status == "succeeded", result.error
    assert "verify" not in events and events.index("load") < events.index("analyze")


async def test_an_intact_named_resume_keeps_the_pairs_and_loads_only_the_rest(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job, expected, _ = await _crash_after_three_load_batches(world, monkeypatch)
    total = len(await _left_keys(world, job))
    loads = hook(monkeypatch, "load_pair_batch")
    cleared = hook(monkeypatch, "delete_pair_batch")
    result = await run_parity(job, world.uow, slice_keys=7, key_batch=10)
    assert result.status == "succeeded", result.error
    await assert_run_equals(world, job, expected)
    assert cleared.n == 0  # the 20 loaded pairs were verified, not discarded
    assert loads.n == -(-(total - 20) // 10)  # only the keys after the last loaded one


async def test_identity_resume_skips_committed_slices(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    rng = random.Random(7)  # noqa: S311 - deterministic test data
    keys = [f"k{i:04}" for i in range(400)]
    left = {k: h(k) for k in keys if rng.random() < 0.9}
    right = {k: (h(k) if rng.random() < 0.8 else h(k + "!")) for k in keys if rng.random() < 0.9}
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur(left))
    await world.current(new, cur(right))
    expected = diff_sides(left, right)
    job = await world.parity_job(legacy, new)
    hook(monkeypatch, "compare_slice", 4, after=True)  # the 4th slice rolls back with its diffs
    with pytest.raises(Crash):
        await run_parity(job, world.uow, slice_keys=37)
    parity_id = (await world.run_row(job))["parity_id"]
    done = await slice_rows(world, parity_id)
    assert len(done) == 3
    monkeypatch.undo()
    compared = hook(monkeypatch, "compare_slice")
    result = await run_parity(job, world.uow, slice_keys=37)
    assert result.status == "succeeded", result.error
    row = await assert_run_equals(world, job, expected)
    slices = await slice_rows(world, parity_id)
    assert slices[:3] == done
    assert compared.n == len(slices) - 3  # only the gaps were compared
    assert sum(s["matched"] for s in slices) == row["matched"] == expected.matched
    assert sum(s["left_count"] for s in slices) == len(left)
    assert sum(s["right_count"] for s in slices) == len(right)


async def test_concurrent_writer_between_slices_totals_are_slice_sums(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A delta adds and deletes keys on the current side between slices. Each slice counts in its
    own snapshot, so totals = sum of the slice rows, matched >= 0 and nothing is counted twice."""
    keys = [f"k{i:04}" for i in range(300)]
    left = {k: h(k) for k in keys}  # current side
    right = {k: h(k) for k in keys}  # shadow, identical: everything matches at first
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur(left))
    await world.current(new, cur(right))
    job = await world.parity_job(legacy, new)

    added = {"k0105a": h("new"), "k0155a": h("new"), "k0250x": h("new")}
    deleted = ["k0010", "k0020", "k0030", "k0200", "k0201", "k0299"]

    async def delta() -> None:
        async with transaction(world.engine, "delta") as conn:
            await conn.execute(
                text(
                    "DELETE FROM landing.source_record_current WHERE source_system_id = :s "
                    "AND entity = :e AND source_key = ANY(CAST(:k AS text[]))"
                ),
                {"s": legacy.source_system_id, "e": legacy.entity, "k": deleted},
            )
        await world.current(legacy, cur(added))

    calls = hook(monkeypatch, "compare_slice")
    uow = after_tx(world.uow, delta, lambda: calls.n == 1)  # after the first slice committed
    result = await run_parity(job, uow, slice_keys=50)
    assert result.status == "succeeded", result.error
    row = await world.run_row(job)
    slices = await slice_rows(world, row["parity_id"])
    first_hi = slices[0]["hi_key"]
    assert first_hi is not None and len(slices) >= 5

    # expected: the first slice saw the data before the delta, every later slice the data after it
    after_left = {k: v for k, v in left.items() if k not in deleted} | added
    early = diff_sides(
        {k: v for k, v in left.items() if k < first_hi},
        {k: v for k, v in right.items() if k < first_hi},
    )
    late = diff_sides(
        {k: v for k, v in after_left.items() if k >= first_hi},
        {k: v for k, v in right.items() if k >= first_hi},
    )
    want = (
        early.matched + late.matched,
        early.missing_left + late.missing_left,
        early.missing_right + late.missing_right,
        early.differing + late.differing,
    )
    assert counts(row) == want
    assert all(s["matched"] >= 0 for s in slices) and row["matched"] >= 0
    assert (
        sum(s["matched"] for s in slices),
        sum(s["missing_left"] for s in slices),
        sum(s["missing_right"] for s in slices),
        sum(s["differing"] for s in slices),
    ) == want
    early_left = len([k for k in left if k < first_hi])
    late_left = len([k for k in after_left if k >= first_hi])
    assert sum(s["left_count"] for s in slices) == early_left + late_left
    # the deleted keys of the FIRST slice's range were counted before they vanished: not a recount
    assert slices[0]["left_count"] == len([k for k in left if k < first_hi])
    assert result.rows_received == sum(s["left_count"] + s["right_count"] for s in slices)


async def test_cancel_between_identity_slices(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({f"k{i:04}": h(str(i)) for i in range(200)}))
    await world.current(new, cur({f"k{i:04}": h(str(i)) for i in range(200)}))
    job = await world.parity_job(legacy, new)
    calls = hook(monkeypatch, "compare_slice")

    async def cancel() -> None:
        async with transaction(world.engine, "api") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET control_request = 'cancel', "
                    "control_requested_by = 'app/jane' WHERE job_id = :j"
                ),
                {"j": job.job_id},
            )

    uow = after_tx(world.uow, cancel, lambda: calls.n == 1)
    result = await run_parity(job, uow, slice_keys=40)
    assert result.status == "cancelled"
    row = await world.run_row(job)
    assert (
        row["status"] == "failed" and row["error"] == "cancelled by operator"
    )  # who: the control log
    assert row["finished_at"] is not None
    assert await world.job_status(job) == "cancelled"
    async with transaction(
        world.engine, "test"
    ) as conn:  # the control log: honoured, by the requester
        honoured = (
            await conn.execute(
                text(
                    "SELECT action, outcome, actor FROM landing.ingest_job_control "
                    "WHERE job_id = :j"
                ),
                {"j": job.job_id},
            )
        ).all()
    assert [tuple(r) for r in honoured] == [("cancel", "honoured", "app/jane")]
    assert calls.n == 1  # no slice ran after the request
    assert len(await slice_rows(world, row["parity_id"])) == 1


async def test_cancel_between_pair_batches(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    job, _ = await named_world(world, monkeypatch)
    calls = hook(monkeypatch, "load_pair_batch")

    async def cancel() -> None:
        async with transaction(world.engine, "api") as conn:
            await conn.execute(
                text(
                    "UPDATE landing.ingest_job SET control_request = 'cancel', "
                    "control_requested_by = 'app/jane' WHERE job_id = :j"
                ),
                {"j": job.job_id},
            )

    uow = after_tx(world.uow, cancel, lambda: calls.n == 2)
    result = await run_parity(job, uow, key_batch=10)
    assert result.status == "cancelled"
    row = await world.run_row(job)
    assert row["error"] == "cancelled by operator"  # who: the control log and calls.n == 2
    assert await world.job_status(job) == "cancelled"
    assert await pair_count(world, row["parity_id"]) == 0  # the job's end deletes the scratch


async def test_lost_lease_between_slices_writes_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({f"k{i:04}": h(str(i)) for i in range(200)}))
    await world.current(new, cur({f"k{i:04}": h(str(i)) for i in range(200)}))
    job = await world.parity_job(legacy, new)
    calls = hook(monkeypatch, "compare_slice")

    async def steal() -> None:
        async with transaction(world.engine, "reclaimer") as conn:
            await conn.execute(
                text("UPDATE landing.ingest_job SET lease_owner = 'worker-2' WHERE job_id = :j"),
                {"j": job.job_id},
            )

    result = await run_parity(job, after_tx(world.uow, steal, lambda: calls.n == 1), slice_keys=40)
    assert result.status == "lost"
    row = await world.run_row(job)
    assert row["status"] == "running" and row["error"] is None
    assert await world.job_status(job) == "running"
    assert calls.n == 1


async def test_unfinished_shadow_side_is_refused_at_run_time(world: World) -> None:
    feed = await world.feed()
    await world.current(feed, cur({"a": h("1")}))
    shadow = await world.shadow(feed, {"a": (h("1"), None, False)}, status="queued")
    job = await world.parity_job(Side(feed.source_system_id, feed.entity), shadow)
    result = await run_parity(job, world.uow)
    assert result.status == "failed"
    row = await world.run_row(job)
    assert row["status"] == "failed"
    assert (
        row["error"] == f"ShadowNotReadyError: shadow job {shadow.shadow_job_id} has not succeeded"
    )
    assert await world.diffs(row["parity_id"]) == []


async def test_run_started_at_is_the_start_of_the_comparison(world: World) -> None:
    feed = await world.feed()
    await world.current(feed, cur({"a": h("1")}))
    shadow = await world.shadow(feed, {"a": (h("1"), None, False)})
    job = await world.parity_job(Side(feed.source_system_id, feed.entity), shadow)
    enqueued = (await world.run_row(job))["started_at"]
    await run_parity(job, world.uow)
    row = await world.run_row(job)
    assert row["started_at"] > enqueued and row["finished_at"] >= row["started_at"]


async def test_projection_mode_ignores_payload_differences(world: World) -> None:
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    left = await world.shadow(
        legacy,
        {
            "1": (h("raw-l1"), h("p1"), False),
            "2": (h("raw-l2"), h("p2"), False),
            "3": (h("raw-l3"), h("p3"), False),
        },
    )
    right = await world.shadow(
        new,
        {
            "1": (h("raw-r1"), h("p1"), False),  # raw differs, projection equal -> matched
            "2": (h("raw-r2"), h("p2-changed"), False),
            "4": (h("raw-r4"), h("p4"), False),
        },
    )
    job = await world.parity_job(left, right, mode="projection_hash")
    await run_parity(job, world.uow)
    row = await world.run_row(job)
    assert counts(row) == (1, 1, 1, 1)
    # the same shadows compared on raw payload hashes: nothing matches
    job2 = await world.parity_job(left, right, mode="payload_hash")
    await run_parity(job2, world.uow)
    assert counts(await world.run_row(job2)) == (0, 1, 1, 2)


async def test_projection_mode_without_projection_hashes_fails_the_run(world: World) -> None:
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    left = await world.shadow(legacy, {"1": (h("a"), None, False)})
    right = await world.shadow(new, {"1": (h("a"), h("a"), False)})
    job = await world.parity_job(left, right, mode="projection_hash")
    result = await run_parity(job, world.uow)
    assert result.status == "failed" and not result.retryable
    row = await world.run_row(job)
    assert row["status"] == "failed" and row["finished_at"] is not None
    assert "no projection hash" in str(row["error"])
    assert await world.job_status(job) == "failed"


async def test_purged_shadow_side_is_refused(world: World) -> None:
    feed = await world.feed()
    await world.current(feed, cur({"a": h("1")}))
    shadow = await world.shadow(feed, {"a": (h("1"), None, False)})
    job = await world.parity_job(Side(feed.source_system_id, feed.entity), shadow)
    async with transaction(world.engine, "t") as conn:  # retention purge between enqueue and run
        await conn.execute(
            text("UPDATE landing.ingest_job SET shadow_purged_at = now() WHERE job_id = :j"),
            {"j": shadow.shadow_job_id},
        )
    result = await run_parity(job, world.uow)
    assert result.status == "failed" and "purged" in str(result.error)
    row = await world.run_row(job)
    assert row["status"] == "failed" and "purged" in str(row["error"])
    assert await world.diffs(row["parity_id"]) == []


async def _volume_data(world: World, n: int) -> tuple[Side, Side]:
    """Current state: keys 1..n. Shadow: same, minus every 1000th key (missing_shadow), with every
    500th key (offset 1) changed, plus 500 extra keys."""
    legacy = await world.feed("tix_legacy")
    shadow_feed = await world.feed("tix_new")
    shadow = await world.shadow(shadow_feed)
    async with transaction(world.engine, "t") as conn:
        await conn.execute(
            text(
                "INSERT INTO landing.source_record_current (source_system_id, entity, source_key, "
                "payload_hash, is_deleted, last_received_at) SELECT :s, :e, 'K' || lpad(i::text, 9, '0'), "
                "sha256(convert_to(i::text, 'UTF8')), false, now() FROM generate_series(1, :n) i"
            ),
            {"s": legacy.source_system_id, "e": legacy.entity, "n": n},
        )
        await conn.execute(
            text(
                "INSERT INTO landing.shadow_record (job_id, source_key, payload_hash) "
                "SELECT :j, 'K' || lpad(i::text, 9, '0'), "
                "sha256(convert_to(i::text || CASE WHEN i % 500 = 1 THEN 'x' ELSE '' END, 'UTF8')) "
                "FROM generate_series(1, :n + 500) i WHERE i % 1000 <> 0 OR i > :n"
            ),
            {"j": shadow.shadow_job_id, "n": n},
        )
        await conn.execute(text("ANALYZE landing.source_record_current"))
        await conn.execute(text("ANALYZE landing.shadow_record"))
    return Side(legacy.source_system_id, legacy.entity), shadow


@pytest.mark.parametrize("n", [100_000, 1_000_000])
async def test_volume_identity_keys(world: World, n: int) -> None:
    left, right = await _volume_data(world, n)
    job = await world.parity_job(left, right)
    tracemalloc.start()
    t0 = time.perf_counter()
    result = await run_parity(job, world.uow)
    wall = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    print(f"\nVOLUME identity n={n:,}: wall={wall:.1f}s python_peak={peak / 1e6:.2f} MB")
    assert result.status == "succeeded", result.error
    row = await world.run_row(job)
    missing_right = n // 1000
    differing = len([i for i in range(1, n + 1) if i % 500 == 1])
    assert counts(row) == (n - missing_right - differing, 500, missing_right, differing)
    assert peak < 32 * 1024 * 1024  # flat: does not grow with the number of keys


async def test_volume_named_key_map(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    n = 200_000
    monkeypatch.setitem(parity._KEY_MAPS, "t_identity_named", lambda k: k)
    left, right = await _volume_data(world, n)
    job = await world.parity_job(left, right, key_map="t_identity_named")
    tracemalloc.start()
    t0 = time.perf_counter()
    result = await run_parity(job, world.uow)
    wall = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    print(f"\nVOLUME named n={n:,}: wall={wall:.1f}s python_peak={peak / 1e6:.2f} MB")
    assert result.status == "succeeded", result.error
    differing = len([i for i in range(1, n + 1) if i % 500 == 1])
    assert counts(await world.run_row(job)) == (
        n - n // 1000 - differing,
        500,
        n // 1000,
        differing,
    )
    assert peak < 32 * 1024 * 1024


# ---- cold review round 1: P1 (range-bounded named slices), D1 (diff cap), P3 (batched pair purge)


def reverse_map(n: int) -> Callable[[str], str | None]:
    """L<i> -> R<n-1-i>: mapped right keys run in the OPPOSITE order of the left keys (so a
    left-key range of pairs maps to scattered right keys); every 5th left key maps to nothing."""

    def to_right(key: str) -> str | None:
        i = int(key[1:])
        return None if i % 5 == 0 else f"R{n - 1 - i:04}"

    return to_right


async def reversed_world(
    world: World, monkeypatch: pytest.MonkeyPatch, n: int = 150
) -> tuple[JobRow, Any]:
    rng = random.Random(23)  # noqa: S311 - deterministic test data
    left = {f"L{i:04}": h(f"v{i}") for i in range(n) if rng.random() < 0.9}
    right = {
        f"R{n - 1 - i:04}": (h(f"v{i}") if rng.random() < 0.8 else h(f"v{i}!"))
        for i in range(n)
        if rng.random() < 0.9
    }
    monkeypatch.setitem(parity._KEY_MAPS, "t_reversed", reverse_map(n))
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur(left))
    await world.current(new, cur(right))
    expected = diff_sides(left, right, reverse_map(n))
    assert expected.missing_left and expected.missing_right and expected.differing
    return await world.parity_job(legacy, new, key_map="t_reversed"), expected


async def test_named_slices_with_a_non_contiguous_map_match_the_oracle(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Many small slices of every family (left, right, unmapped) still give exactly the oracle's
    diffs and counts when the map scatters left-key order across the right key space."""
    job, expected = await reversed_world(world, monkeypatch)
    result = await run_parity(job, world.uow, slice_keys=7, key_batch=9)
    assert result.status == "succeeded", result.error
    row = await assert_run_equals(world, job, expected)
    slices = await slice_rows(world, row["parity_id"])
    fams = {
        "left": [s for s in slices if s["slice_no"] < parity_store.RIGHT_FAMILY],
        "right": [
            s
            for s in slices
            if parity_store.RIGHT_FAMILY <= s["slice_no"] < parity_store.UNMAPPED_FAMILY
        ],
        "unmapped": [s for s in slices if s["slice_no"] >= parity_store.UNMAPPED_FAMILY],
    }
    for name, fam in fams.items():
        assert len(fam) > 2, name
        spans = sorted((s["lo_key"] or "", s["hi_key"] or "\U0010ffff") for s in fam)
        assert spans[0][0] == "" and spans[-1][1] == "\U0010ffff", name
        assert all(a[1] == b[0] for a, b in itertools.pairwise(spans)), name  # a partition
    # Every slice holds at most about slice_keys keys of either side (bounds are per source).
    assert max(s["left_count"] + s["right_count"] for s in slices) <= 2 * 7
    unmapped = reverse_map(150)
    assert sum(s["missing_right"] for s in fams["unmapped"]) == len(
        [d for d in expected.diffs if d.kind == "missing_right" and unmapped(d.left_key) is None]
    )
    assert await pair_count(world, row["parity_id"]) == 0


async def test_named_left_and_right_slices_read_only_their_range_of_each_side(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1: each left / right slice of the named path bounds BOTH the pairs and the right side to
    its [lo, hi): the plan of every bounded slice has an index range condition on
    parity_pair.right_key and on the right side's source_key (no whole-side join per slice)."""
    job, expected = await reversed_world(world, monkeypatch)
    plans: list[tuple[str, str]] = []

    class Spy:
        def __init__(self, conn: Any, name: str) -> None:
            self.conn, self.name = conn, name

        async def execute(self, stmt: Any, params: Any = None) -> Any:
            # Seq scans off for the EXPLAIN only, so the tiny test tables still show which index
            # conditions the statement CAN use (an unbounded side has none on its key).
            await self.conn.execute(text("SET LOCAL enable_seqscan = off"))
            plan = (await self.conn.execute(text("EXPLAIN " + stmt.text), params)).all()
            await self.conn.execute(text("SET LOCAL enable_seqscan = on"))
            plans.append((self.name, "\n".join(str(r[0]) for r in plan)))
            return await self.conn.execute(stmt, params)

    for name in ("compare_left_slice", "compare_right_slice"):
        orig = getattr(ParityStore, name)

        def make(orig: Any, name: str) -> Any:
            async def wrapper(
                self: ParityStore, run: Any, no: int, lo: Any, hi: Any, *a: Any
            ) -> Any:
                if lo is None or hi is None:
                    return await orig(self, run, no, lo, hi, *a)
                return await orig(ParityStore(Spy(self.conn, name)), run, no, lo, hi, *a)  # type: ignore[arg-type]

            return wrapper

        monkeypatch.setattr(ParityStore, name, make(orig, name))
    result = await run_parity(job, world.uow, slice_keys=11, key_batch=50)
    assert result.status == "succeeded", result.error
    await assert_run_equals(world, job, expected)
    assert {n for n, _ in plans} == {"compare_left_slice", "compare_right_slice"}
    for name, plan in plans:
        conds = [line for line in plan.splitlines() if "Index Cond" in line]
        assert any("right_key >=" in c and "right_key <" in c for c in conds), (name, plan)
        assert any("source_key >=" in c and "source_key <" in c for c in conds), (name, plan)


async def test_a_run_past_the_diff_cap_stops_failed_and_truncated(world: World) -> None:
    """D1: at most max_diffs diffs are stored; the run stops failed (not retried) with truncated
    set, keeping the counts of the slices it committed."""
    legacy = await world.feed("tix_legacy")
    new = await world.feed("tix_new")
    await world.current(legacy, cur({f"k{i:04}": h(str(i)) for i in range(120)}))
    await world.current(new, cur({f"k{i:04}": h(f"{i}!") for i in range(120)}))  # all differ
    job = await world.parity_job(legacy, new)
    result = await run_parity(job, world.uow, slice_keys=10, max_diffs=25)
    assert result.status == "failed" and not result.retryable
    row = await world.run_row(job)
    assert row["status"] == "failed" and "CEM_INGEST_PARITY_MAX_DIFFS" in str(row["error"])
    assert len(await world.diffs(row["parity_id"])) == 25  # exactly the cap is stored
    assert 25 < int(row["differing"]) < 120  # counts of the committed slices, then it stopped
    async with transaction(world.engine, "test") as conn:
        truncated = (
            await conn.execute(
                text("SELECT truncated FROM landing.parity_run WHERE parity_id = :p"),
                {"p": row["parity_id"]},
            )
        ).scalar_one()
    assert truncated is True
    assert await world.job_status(job) == "failed"
    # Under the cap: nothing truncated.
    ok = await world.parity_job(legacy, new)
    assert (await run_parity(ok, world.uow, slice_keys=10, max_diffs=120)).status == "succeeded"


async def test_pairs_of_a_closed_run_are_swept_in_batches_and_a_running_run_keeps_its_own(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P3: a parity job that ends while its run holds pairs (here: cancelled by a reclaim-like
    status change) closes the run in the trigger WITHOUT deleting the pairs inline; the batched
    sweep deletes them later, and never touches the pairs of a run still running."""
    from cem.ingestion.scheduler import purge_parity_pairs

    job, _ = await named_world(world, monkeypatch)
    hook(monkeypatch, "compare_left_slice", 1)  # pairs loaded, then the worker dies
    with pytest.raises(Crash):
        await run_parity(job, world.uow, slice_keys=20, key_batch=10)
    parity_id = (await world.run_row(job))["parity_id"]
    loaded = await pair_count(world, parity_id)
    assert loaded > 20
    monkeypatch.undo()
    monkeypatch.setitem(parity._KEY_MAPS, "t_named", to_new)
    other, _ = await named_world(world, monkeypatch, seed=12)  # a second run, left running
    hook(monkeypatch, "compare_left_slice", 1)
    with pytest.raises(Crash):
        await run_parity(other, world.uow, slice_keys=20, key_batch=10)
    other_id = (await world.run_row(other))["parity_id"]
    other_loaded = await pair_count(world, other_id)
    async with transaction(world.engine, "test") as conn:
        await conn.execute(
            text(
                "UPDATE landing.ingest_job SET status = 'failed', finished_at = now(), "
                "lease_owner = NULL, lease_until = NULL WHERE job_id = :j"
            ),
            {"j": job.job_id},
        )
    assert (await world.run_row(job))["status"] == "failed"  # closed by the trigger
    assert await pair_count(world, parity_id) == loaded  # ... which no longer deletes inline
    assert await purge_parity_pairs(world.engine, 7, "test") >= loaded
    assert await pair_count(world, parity_id) == 0
    assert await pair_count(world, other_id) == other_loaded  # a running run keeps its pairs
