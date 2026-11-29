"""Scheduler tick and the daily maintenance loop (no database)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from structlog.testing import capture_logs

from cem.config import Settings
from cem.ingestion import scheduler
from cem.ingestion.scheduling import FeedState
from cem.ingestion.service import PRIORITY
from tests.unit.fakes_orchestration import FakeJobDB, FakeJobStore

NOW = datetime(2026, 11, 27, 12, tzinfo=UTC)
HOUR = timedelta(hours=1)


def feed(entity: str, ssid: int = 1, **kw: Any) -> FeedState:
    base: dict[str, Any] = dict(
        source_system_id=ssid, source_system="sf", entity=entity, is_enabled=True,
        retired_at=None, paused_until=None, expected_interval=HOUR,
        last_success_at=NOW - 2 * HOUR, has_active_job=False,
    )  # fmt: skip
    base.update(kw)
    return FeedState(**base)


def cfg(**kw: Any) -> Settings:
    return Settings(_env_file=None, ingest_scheduler_tick_s=0.001, **kw)  # type: ignore[call-arg]


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> FakeJobDB:
    d = FakeJobDB()

    @asynccontextmanager
    async def fake_tx(engine: Any, actor: str) -> AsyncIterator[None]:
        assert actor == "scheduler"
        yield None

    monkeypatch.setattr(scheduler, "transaction", fake_tx)
    monkeypatch.setattr(scheduler, "JobStore", lambda conn: FakeJobStore(d))
    loaders = [
        SimpleNamespace(source_system="sf", entity=e)
        for e in ("account", "deal", "paused", "off", "fresh", "busy", "retired")
    ]
    monkeypatch.setattr(scheduler, "all_loaders", lambda: loaders)
    return d


# ---- tick -----------------------------------------------------------------------------------


async def test_tick_enqueues_due_feeds_only(db: FakeJobDB) -> None:
    db.feeds = [
        feed("account"),  # due
        feed("deal", last_success_at=None),  # never loaded: due
        feed("paused", paused_until=NOW + HOUR),
        feed("off", is_enabled=False),
        feed("fresh", last_success_at=NOW - timedelta(minutes=5)),
        feed("busy", has_active_job=True),
        feed("noloader"),  # due, but no registered loader
        feed("retired", retired_at=NOW - HOUR),
    ]
    n = await scheduler.tick(None, cfg(ingest_max_attempts=7), NOW)  # type: ignore[arg-type]
    assert n == 2
    assert sorted(e["entity"] for e in db.enqueued) == ["account", "deal"]
    first = db.enqueued[0]
    assert first["kind"] == "scheduled"
    assert first["priority"] == PRIORITY["scheduled"]
    assert first["requested_by"] == "scheduler" and first["max_attempts"] == 7


async def test_two_ticks_do_not_double_enqueue(db: FakeJobDB) -> None:
    db.feeds = [feed("account"), feed("deal")]
    assert await scheduler.tick(None, cfg(), NOW) == 2  # type: ignore[arg-type]
    assert await scheduler.tick(None, cfg(), NOW) == 0  # type: ignore[arg-type]
    assert len(db.jobs) == 2


async def test_a_racing_enqueue_is_coalesced_not_counted(db: FakeJobDB) -> None:
    """feed_states said due, but another scheduler/manual start won: enqueue returns created=False."""
    db.feeds = [feed("account")]
    real = FakeJobStore.feed_states

    async def stale(self: FakeJobStore) -> list[FeedState]:
        states = await real(self)
        db.add(99, entity="account", source_system_id=1)  # appears after the snapshot
        return states

    FakeJobStore.feed_states = stale  # type: ignore[method-assign]
    try:
        assert await scheduler.tick(None, cfg(), NOW) == 0  # type: ignore[arg-type]
    finally:
        FakeJobStore.feed_states = real  # type: ignore[method-assign]
    assert len(db.jobs) == 1


# ---- run_scheduler --------------------------------------------------------------------------


class Harness:
    """Replaces ``tick`` and ``purge_shadow``; stops the loop after ``ticks`` passes."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, ticks: int) -> None:
        self.stop = asyncio.Event()
        self.ticks = 0
        self.purges = 0
        self.limit = ticks
        self.day = 0
        self.tick_errors: dict[int, Exception] = {}
        self.purge_errors: dict[int, Exception] = {}
        self.purge_calls = 0
        monkeypatch.setattr(scheduler, "tick", self._tick)
        monkeypatch.setattr(scheduler, "purge_shadow", self._purge)
        monkeypatch.setattr(scheduler, "purge_full_compare_seen", self._purge_seen)
        self.seen_purges = 0
        self.seen_errors: dict[int, Exception] = {}

    def clock(self) -> datetime:
        return NOW + timedelta(days=self.day)

    async def _tick(self, engine: Any, settings: Settings, now: datetime | None = None) -> int:
        self.ticks += 1
        if self.ticks >= self.limit:
            self.stop.set()
        if err := self.tick_errors.get(self.ticks):
            raise err
        return 0

    async def _purge_seen(self, engine: Any, batch: int) -> int:
        self.seen_purges += 1
        if err := self.seen_errors.get(self.seen_purges):
            raise err
        return 0

    async def _purge(self, engine: Any, days: int, batch: int) -> int:
        self.purge_calls += 1
        if err := self.purge_errors.get(self.purge_calls):
            raise err
        self.purges += 1
        return 0

    async def run(self, **kw: Any) -> None:
        await asyncio.wait_for(
            scheduler.run_scheduler(None, cfg(), stop=self.stop, clock=self.clock, **kw),  # type: ignore[arg-type]
            2,
        )


async def test_maintenance_runs_once_per_utc_day(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, ticks=6)
    orig = h._tick

    async def tick(engine: Any, settings: Settings, now: datetime | None = None) -> int:
        n = await orig(engine, settings, now)
        if h.ticks == 3:
            h.day = 1  # the UTC date moves on after the third tick
        return n

    monkeypatch.setattr(scheduler, "tick", tick)
    await h.run()
    assert h.ticks == 6
    assert h.purges == 2  # tick 1 (day 0) and tick 4 (day 1); not on the other ticks


async def test_purge_args_come_from_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[int, int]] = []

    async def purge(engine: Any, days: int, batch: int) -> int:
        seen.append((days, batch))
        return 0

    h = Harness(monkeypatch, ticks=1)
    monkeypatch.setattr(scheduler, "purge_shadow", purge)
    stop = h.stop
    await asyncio.wait_for(
        scheduler.run_scheduler(
            None,
            cfg(shadow_retention_days=45, shadow_purge_batch=123),
            stop=stop,
            clock=h.clock,  # type: ignore[arg-type]
        ),
        2,
    )
    assert seen == [(45, 123)]


async def test_a_failed_tick_does_not_stop_the_loop_or_the_purge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=3)
    h.tick_errors = {1: ConnectionError("db blip")}
    await h.run()
    assert h.ticks == 3  # kept ticking
    assert h.purges == 1  # maintenance still ran on the failed first pass, once


async def test_a_failed_purge_is_retried_next_tick(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, ticks=3)
    h.purge_errors = {1: ConnectionError("db blip")}
    await h.run()
    assert h.ticks == 3
    assert (h.purge_calls, h.purges) == (2, 1)  # failed, retried, then done for the day


async def test_once_runs_one_pass_and_returns(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, ticks=99)
    await h.run(once=True)
    assert (h.ticks, h.purges) == (1, 1)


async def test_once_reraises_the_tick_error_after_trying_maintenance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)
    h.tick_errors = {1: ConnectionError("db down")}
    with pytest.raises(ConnectionError):
        await h.run(once=True)
    assert h.purges == 1


async def test_stop_before_start_does_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, ticks=99)
    h.stop.set()
    await h.run()
    assert (h.ticks, h.purges) == (0, 0)


# ---- purge_shadow ---------------------------------------------------------------------------


async def test_purge_shadow_walks_jobs_by_job_id_and_last_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """(deleted, job_id, last_key): pass job+key back while last_key is set; when it is NULL the
    next call has no job; stop on a NULL job_id."""
    results = [
        (50_000, 7, "k50000"),  # job 7, more to come
        (120, 7, None),  # job 7 done
        (3, 9, None),  # job 9 done in one call
        (0, None, None),  # nothing due
    ]
    opened = 0
    params: list[dict[str, Any]] = []

    class Conn:
        async def execute(self, stmt: Any, p: dict[str, Any]) -> Any:
            params.append(p)
            return SimpleNamespace(one=lambda: results.pop(0))

    @asynccontextmanager
    async def tx(engine: Any, actor: str) -> AsyncIterator[Conn]:
        nonlocal opened
        opened += 1  # one transaction per call, so each batch commits on its own
        yield Conn()

    monkeypatch.setattr(scheduler, "transaction", tx)
    assert await scheduler.purge_shadow(None, 30, 50_000) == 50_123  # type: ignore[arg-type]
    assert opened == 4
    assert [(p["job_id"], p["after_key"]) for p in params] == [
        (None, None),
        (7, "k50000"),
        (None, None),
        (None, None),
    ]
    assert params[0]["d"] == 30 and params[0]["batch"] == 50_000


async def test_seen_key_purge_runs_with_the_shadow_purge_and_fails_independently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=2)
    h.seen_errors = {1: ConnectionError("db blip")}
    await h.run()
    # the shadow purge ran although the seen purge failed; the day is retried, both ran again
    assert (h.purges, h.seen_purges) == (2, 2)


# ---- logging --------------------------------------------------------------------------------


async def test_failures_are_logged_with_error_fields_and_a_stable_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=1)
    h.tick_errors = {1: ConnectionError("db blip")}
    h.purge_errors = {1: ConnectionError("db blip")}
    with capture_logs() as events:
        await h.run()
    (tick,) = [e for e in events if e["event"] == "scheduler_tick_failed"]
    assert (tick["log_level"], tick["error_code"], tick["error_type"]) == (
        "error", "scheduler_tick_failed", "ConnectionError",
    )  # fmt: skip
    assert isinstance(tick["exc_info"], ConnectionError)
    (maint,) = [e for e in events if e["event"] == "scheduler_maintenance_failed"]
    assert (maint["task"], maint["error_code"]) == ("shadow", "scheduler_maintenance_failed")
    assert isinstance(maint["exc_info"], ConnectionError)


async def test_scheduler_started_and_stopped_are_logged(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, ticks=2)
    with capture_logs() as events:
        await h.run()
    names = [e["event"] for e in events if e["event"].startswith("scheduler_")]
    assert names[0] == "scheduler_started" and names[-1] == "scheduler_stopped"
    stopped = events[-1]
    assert stopped["reason"] == "stop" and stopped["duration_ms"] >= 0
    assert events[0]["tick_s"] == 0.001 and events[0]["once"] is False

    h = Harness(monkeypatch, ticks=99)
    with capture_logs() as events:
        await h.run(once=True)
    assert events[-1]["reason"] == "once"


async def test_the_purge_actor_is_recorded_not_always_the_scheduler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    actors: list[str] = []

    class Conn:
        async def execute(self, stmt: Any, p: dict[str, Any]) -> Any:
            return SimpleNamespace(one=lambda: (0, None, None))

    @asynccontextmanager
    async def tx(engine: Any, actor: str) -> AsyncIterator[Conn]:
        actors.append(actor)
        yield Conn()

    monkeypatch.setattr(scheduler, "transaction", tx)
    await scheduler.purge_shadow(None, 30, 10, "cli/jane")  # type: ignore[arg-type]
    await scheduler.purge_full_compare_seen(None, 10, "cli/jane")  # type: ignore[arg-type]
    await scheduler.purge_shadow(None, 30, 10)  # type: ignore[arg-type]
    assert actors == ["cli/jane", "cli/jane", "scheduler"]
