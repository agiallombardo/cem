"""Scheduler tick and the daily maintenance loop (no database)."""

from __future__ import annotations

import asyncio
import time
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


#: The harness's tick interval. Long on purpose: once the pass that sets ``stop`` has run, nothing but
#: ``stop`` can end the inter-tick wait, so no further pass can sneak in. The passes before it are
#: not slowed down: the harness shortens exactly this wait (see ``Harness``).
TICK_S = 5.0


def cfg(**kw: Any) -> Settings:
    return Settings(_env_file=None, ingest_scheduler_tick_s=TICK_S, **kw)  # type: ignore[call-arg]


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

    async def fake_late(conn: Any) -> list[Any]:
        if d.late_error is not None:  # type: ignore[attr-defined]
            raise d.late_error  # type: ignore[attr-defined]
        return list(d.late_rows)  # type: ignore[attr-defined]

    async def fake_health(conn: Any) -> list[Any]:
        if d.health_error is not None:  # type: ignore[attr-defined]
            raise d.health_error  # type: ignore[attr-defined]
        return [
            SimpleNamespace(source_system="sf", entity=e, health=h)
            for e, h in d.health.items()  # type: ignore[attr-defined]
        ]

    d.late_rows, d.late_error, d.health, d.health_error = [], None, {}, None  # type: ignore[attr-defined]
    monkeypatch.setattr(scheduler, "list_late_feeds", fake_late)
    monkeypatch.setattr(scheduler, "list_feed_health", fake_health)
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


async def test_tick_holds_a_feed_off_after_a_failed_job_using_the_retry_settings(
    db: FakeJobDB,
) -> None:
    """Finding G1: a feed whose last job failed is not enqueued again on the next tick; the hold
    comes from CEM_INGEST_RETRY_BASE_S / _MAX_S."""
    db.feeds = [
        feed("account", recent_job_statuses=("failed",), last_job_age_s=40.0),
        feed("deal", recent_job_statuses=("failed",), last_job_age_s=70.0),
    ]
    settings = cfg(ingest_retry_base_s=60.0, ingest_retry_max_s=600.0)
    assert await scheduler.tick(None, settings, NOW) == 1  # type: ignore[arg-type]
    assert [e["entity"] for e in db.enqueued] == ["deal"]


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


async def test_held_feeds_are_counted_and_logged_once_per_entry(db: FakeJobDB) -> None:
    """Finding R5-4: a feed inside the retry hold-off shows as ``held_off`` on every tick, and one
    ``feed_held_off`` event marks its entry (again after it left and re-entered)."""
    settings = cfg(ingest_retry_base_s=60.0, ingest_retry_max_s=600.0)
    held_feed = feed("account", recent_job_statuses=("failed",), last_job_age_s=10.0)
    db.feeds = [
        held_feed,
        feed("deal"),  # due, not held
        feed("fresh", last_success_at=NOW - timedelta(minutes=5), recent_job_statuses=("failed",),
             last_job_age_s=1.0),  # not due anyway: not counted
        feed("noloader", recent_job_statuses=("failed",), last_job_age_s=1.0),  # no loader
    ]  # fmt: skip
    state: set[tuple[str, str]] = set()
    with capture_logs() as events:
        await scheduler.tick(None, settings, NOW, state)  # type: ignore[arg-type]
        await scheduler.tick(None, settings, NOW, state)  # type: ignore[arg-type]
    ticks = [e for e in events if e["event"] == "scheduler_tick"]
    assert [e["held_off"] for e in ticks] == [1, 1]
    entered = [e for e in events if e["event"] == "feed_held_off"]
    assert len(entered) == 1
    assert entered[0]["source_system"] == "sf" and entered[0]["entity"] == "account"
    assert entered[0]["hold_s"] == 60.0 and entered[0]["last_status"] == "failed"
    assert entered[0]["remaining_s"] == 50.0  # 60 s hold, the last job ended 10 s ago
    assert state == {("sf", "account")}

    # The hold ends (the feed is enqueued), then a new failure puts it back: logged again.
    db.feeds = [feed("account", recent_job_statuses=("failed",), last_job_age_s=120.0)]
    with capture_logs() as events:
        await scheduler.tick(None, settings, NOW, state)  # type: ignore[arg-type]
    assert [e["held_off"] for e in events if e["event"] == "scheduler_tick"] == [0]
    assert not [e for e in events if e["event"] == "feed_held_off"]
    assert state == set()
    db.jobs.clear()  # the enqueued job ended
    db.feeds = [held_feed]
    with capture_logs() as events:
        await scheduler.tick(None, settings, NOW, state)  # type: ignore[arg-type]
    assert len([e for e in events if e["event"] == "feed_held_off"]) == 1


async def test_tick_without_a_held_set_still_counts_held_feeds(db: FakeJobDB) -> None:
    db.feeds = [feed("account", recent_job_statuses=("failed",), last_job_age_s=1.0)]
    with capture_logs() as events:
        assert await scheduler.tick(None, cfg(), NOW) == 0  # type: ignore[arg-type]
    assert [e["held_off"] for e in events if e["event"] == "scheduler_tick"] == [1]


# ---- run_scheduler --------------------------------------------------------------------------


class Harness:
    """Replaces ``tick`` and ``purge_shadow``. Every pass is counted (``ticks``). The ``ticks``-th
    pass sets ``stop`` a moment later (so the maintenance it starts has run), and the inter-tick wait
    after it is the full ``TICK_S``: only ``stop`` ends it, no later pass can run. The waits before
    it are shortened to 1 ms. A pass that starts with ``stop`` already set is counted in
    ``late_ticks`` (``run`` asserts there is none)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, ticks: int) -> None:
        self.stop = asyncio.Event()
        self.ticks = 0
        self.purges = 0
        self.limit = ticks
        self.late_ticks = 0
        self.day = 0
        self.tick_errors: dict[int, Exception] = {}
        self.purge_errors: dict[int, Exception] = {}
        self.purge_calls = 0
        real_wait_for = asyncio.wait_for

        async def wait_for(aw: Any, timeout: float | None = None) -> Any:  # noqa: ASYNC109
            if timeout == TICK_S and self.ticks < self.limit:  # the inter-tick wait
                timeout = 0.001
            return await real_wait_for(aw, timeout)

        monkeypatch.setattr(asyncio, "wait_for", wait_for)
        monkeypatch.setattr(scheduler, "tick", self._tick)
        monkeypatch.setattr(scheduler, "purge_shadow", self._purge)
        monkeypatch.setattr(scheduler, "purge_full_compare_seen", self._purge_seen)
        monkeypatch.setattr(scheduler, "purge_parity_pairs", self._purge_pairs)
        self.pair_purges = 0
        self.seen_purges = 0
        self.seen_errors: dict[int, Exception] = {}

    def clock(self) -> datetime:
        return NOW + timedelta(days=self.day)

    async def _tick(
        self,
        engine: Any,
        settings: Settings,
        now: datetime | None = None,
        held: set[tuple[str, str]] | None = None,
    ) -> int:
        self.ticks += 1
        if self.stop.is_set():
            self.late_ticks += 1
        if self.ticks == self.limit:
            # A short real delay: the maintenance task this pass starts (a task of its own, begun
            # at the loop's next wait) has run before the scheduler sees the stop; once stop is set
            # no maintenance is started. The wait after this pass is TICK_S: no pass runs meanwhile.
            asyncio.get_running_loop().call_later(0.02, self.stop.set)
        if err := self.tick_errors.get(self.ticks):
            raise err
        return 0

    async def _purge_seen(self, engine: Any, batch: int) -> int:
        self.seen_purges += 1
        if err := self.seen_errors.get(self.seen_purges):
            raise err
        return 0

    async def _purge_pairs(self, engine: Any, batch: int) -> int:
        self.pair_purges += 1
        return 0

    async def _purge(self, engine: Any, days: int) -> int:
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
        assert self.late_ticks == 0, "a tick ran after stop was set"


async def test_maintenance_runs_once_per_utc_day(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, ticks=6)
    orig = h._tick

    async def tick(
        engine: Any,
        settings: Settings,
        now: datetime | None = None,
        held: set[tuple[str, str]] | None = None,
    ) -> int:
        n = await orig(engine, settings, now, held)
        if h.ticks == 3:
            h.day = 1  # the UTC date moves on after the third tick
        return n

    monkeypatch.setattr(scheduler, "tick", tick)
    await h.run()
    assert h.ticks == 6
    assert h.purges == 2  # tick 1 (day 0) and tick 4 (day 1); not on the other ticks


async def test_maintenance_records_its_start_time_not_its_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run that starts on day 0 and ends on day 1 (a long purge) counts as day 0's: the next pass
    on day 1 is due again, instead of the run's end date postponing it by a day."""
    h = Harness(monkeypatch, ticks=80)

    async def purge(engine: Any, days: int) -> int:
        h.purges += 1
        h.day = 1  # the UTC date moves on while the purge works
        await asyncio.sleep(0.01)
        return 0

    monkeypatch.setattr(scheduler, "purge_shadow", purge)
    await h.run()
    assert h.purges == 2  # day 0's run (ended on day 1), then day 1's own run


async def test_purge_args_come_from_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[int] = []

    async def purge(engine: Any, days: int) -> int:
        seen.append(days)
        return 0

    h = Harness(monkeypatch, ticks=1)
    monkeypatch.setattr(scheduler, "purge_shadow", purge)
    stop = h.stop
    await asyncio.wait_for(
        scheduler.run_scheduler(
            None,
            cfg(shadow_retention_days=45),
            stop=stop,
            clock=h.clock,  # type: ignore[arg-type]
        ),
        2,
    )
    assert seen == [45]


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


async def test_stop_set_during_the_inter_tick_wait_runs_no_further_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=1)  # the wait after pass 1 is TICK_S: only stop ends it
    started = time.monotonic()
    await h.run()
    assert h.ticks == 1 and h.late_ticks == 0
    assert time.monotonic() - started < TICK_S / 2  # stop ended the wait, not the interval


async def test_stop_before_start_does_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, ticks=99)
    h.stop.set()
    await h.run()
    assert (h.ticks, h.purges) == (0, 0)


# ---- purge_shadow ---------------------------------------------------------------------------


class _ShadowDb:
    """Fakes the three steps: ``begin`` rows come from ``due``; the autocommit statements and the
    finish calls are recorded in order."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, due: list[tuple[int, str]]) -> None:
        self.due = due
        self.reread: list[tuple[int, str] | None] = []  # answers of begin(job_id=...) re-reads
        self.detach_errors: list[Exception] = []  # raised by the next autocommit statements
        self.events: list[tuple[str, Any]] = []
        self.opened = 0
        db = self

        class Conn:
            async def execute(self, stmt: Any, p: dict[str, Any] | None = None) -> Any:
                sql = str(stmt)
                if "shadow_purge_begin" in sql:
                    if p and "job_id" in p:  # the re-read of one job after a failed detach
                        db.events.append(("reread", p))
                        again = db.reread.pop(0) if db.reread else None
                        return SimpleNamespace(first=lambda: again)
                    db.events.append(("begin", p))
                    row = db.due.pop(0) if db.due else None
                    return SimpleNamespace(first=lambda: row)
                if "shadow_purge_finish" in sql:
                    db.events.append(("finish", p))
                    return SimpleNamespace(scalar_one=lambda: 1_000)
                db.events.append(("autocommit", sql))
                if db.detach_errors:
                    raise db.detach_errors.pop(0)
                return SimpleNamespace()

        @asynccontextmanager
        async def tx(engine: Any, actor: str) -> AsyncIterator[Conn]:
            db.opened += 1
            db.events.append(("tx", actor))
            yield Conn()

        class Auto:
            @asynccontextmanager
            async def connect(self) -> AsyncIterator[Conn]:
                yield Conn()

        class Engine:
            def execution_options(self, **kw: Any) -> Auto:
                db.events.append(("options", kw))
                return Auto()

        self.engine = Engine()
        monkeypatch.setattr(scheduler, "transaction", tx)

    def steps(self) -> list[str]:
        return [e[0] for e in self.events if e[0] in ("begin", "reread", "autocommit", "finish")]


async def test_purge_shadow_runs_the_three_steps_for_each_due_job_until_none_is_due(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = _ShadowDb(
        monkeypatch, [(7, "attached"), (9, "detach_pending"), (11, "detached"), (12, "absent")]
    )
    total = await scheduler.purge_shadow(db.engine, 30)  # type: ignore[arg-type]
    assert total == 4_000
    assert db.steps() == [
        "begin", "autocommit", "finish",  # attached: DETACH CONCURRENTLY
        "begin", "autocommit", "finish",  # detach_pending: FINALIZE
        "begin", "finish",  # detached: nothing to detach
        "begin", "finish",  # absent: nothing to detach
        "begin",  # nothing due
    ]  # fmt: skip
    statements = [e[1] for e in db.events if e[0] == "autocommit"]
    assert statements == [
        "ALTER TABLE landing.shadow_record DETACH PARTITION landing.shadow_record_j7 CONCURRENTLY",
        "ALTER TABLE landing.shadow_record DETACH PARTITION landing.shadow_record_j9 FINALIZE",
    ]
    assert ("options", {"isolation_level": "AUTOCOMMIT"}) in db.events
    assert next(e[1] for e in db.events if e[0] == "begin") == {"d": 30}
    assert [e[1] for e in db.events if e[0] == "finish"] == [
        {"job_id": 7}, {"job_id": 9}, {"job_id": 11}, {"job_id": 12},
    ]  # fmt: skip


async def test_purge_shadow_with_nothing_due_does_no_detach(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = _ShadowDb(monkeypatch, [])
    assert await scheduler.purge_shadow(db.engine, 45) == 0  # type: ignore[arg-type]
    assert db.steps() == ["begin"]


async def test_purge_shadow_stops_at_a_failed_detach_and_the_job_stays_unstamped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed DETACH raises (the maintenance logs it and retries the day): no finish call, so the
    job is not stamped; the next run's begin finds it again and resumes."""
    db = _ShadowDb(monkeypatch, [(7, "attached"), (9, "attached")])
    db.reread = [(7, "attached")]  # still attached when read again: a real failure

    class Boom(Exception):
        pass

    class Auto:
        def connect(self) -> Any:
            raise Boom("lock timeout")

    class Engine:
        def execution_options(self, **kw: Any) -> Any:
            return Auto()

    with pytest.raises(Boom):
        await scheduler.purge_shadow(Engine(), 30)  # type: ignore[arg-type]
    assert db.steps() == ["begin", "reread"]  # the state is read again before giving up


async def test_a_detach_that_lost_a_race_with_another_purger_is_not_a_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent purgers: our DETACH fails because the other purger detached the partition (state
    now 'detached') or finished the job altogether (no row any more). Neither fails the purge, and
    the other due jobs are still purged."""
    db = _ShadowDb(monkeypatch, [(7, "attached"), (9, "attached"), (11, "attached")])

    class DriverError(RuntimeError):  # carries the driver's error as a SQLAlchemy DBAPIError does
        orig = SimpleNamespace(sqlstate="42P01")

    db.detach_errors = [DriverError("is not a partition"), RuntimeError("no such partition")]
    db.reread = [(7, "detached"), None]
    from structlog.testing import capture_logs

    with capture_logs() as events:
        total = await scheduler.purge_shadow(db.engine, 30)  # type: ignore[arg-type]
    handled = [e for e in events if e["event"] == "shadow_detach_handled_elsewhere"]
    assert [(e["partition_state"], e["previous_state"]) for e in handled] == [
        ("detached", "attached"),  # the re-read state, then the state before the detach
        ("none", "attached"),  # no row any more
    ]
    assert [(e["job_id"], e["error_type"], e["sqlstate"]) for e in handled] == [
        (7, "DriverError", "42P01"),
        (9, "RuntimeError", None),  # an error without a SQLSTATE
    ]
    purged = [e for e in events if e["event"] == "shadow_job_purged"]
    assert [
        (e["job_id"], e["partition_state"], e.get("previous_state", "absent")) for e in purged
    ] == [
        (7, "detached", "attached"),  # a concurrent purger moved it: both states
        (11, "attached", "absent"),  # nobody did: no previous_state
    ]
    assert db.steps() == [
        "begin", "autocommit", "reread", "finish",  # detached meanwhile: finish it
        "begin", "autocommit", "reread",  # stamped by the other purger: nothing left, no finish
        "begin", "autocommit", "finish",  # the next job is purged normally
        "begin",
    ]  # fmt: skip
    assert total == 2_000
    assert [e[1] for e in db.events if e[0] == "finish"] == [{"job_id": 7}, {"job_id": 11}]


async def test_a_detach_failure_with_the_partition_still_attached_still_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = _ShadowDb(monkeypatch, [(7, "attached")])
    db.detach_errors = [RuntimeError("lock timeout")]
    db.reread = [(7, "attached")]
    with pytest.raises(RuntimeError, match="lock timeout"):
        await scheduler.purge_shadow(db.engine, 30)  # type: ignore[arg-type]
    assert "finish" not in db.steps()


async def test_seen_key_purge_runs_with_the_shadow_purge_and_fails_independently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=2)
    h.seen_errors = {1: ConnectionError("db blip")}
    await h.run()
    # the shadow purge ran although the seen purge failed; the day is retried, both ran again
    assert (h.purges, h.seen_purges) == (2, 2)
    assert h.pair_purges == 2  # the parity pair sweep runs in the same maintenance pass


async def test_ticks_keep_running_while_maintenance_works_and_it_runs_one_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=5)
    release = asyncio.Event()
    started = 0
    active = 0
    overlapped = False

    async def slow_purge(engine: Any, days: int) -> int:
        nonlocal started, active, overlapped
        started += 1
        active += 1
        overlapped = overlapped or active > 1
        await release.wait()
        active -= 1
        return 0

    monkeypatch.setattr(scheduler, "purge_shadow", slow_purge)
    orig = h._tick

    async def tick(
        engine: Any,
        settings: Settings,
        now: datetime | None = None,
        held: set[tuple[str, str]] | None = None,
    ) -> int:
        n = await orig(engine, settings, now, held)
        if h.ticks == 4:
            release.set()  # the purge finishes only after several ticks went by
        return n

    monkeypatch.setattr(scheduler, "tick", tick)
    await h.run()
    assert h.ticks == 5  # ticks were not held up by the purge
    assert started == 1 and not overlapped  # one maintenance run at a time


async def test_maintenance_is_cancelled_cleanly_when_the_scheduler_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=2)
    cancelled = False

    async def never_ending(engine: Any, days: int) -> int:
        nonlocal cancelled
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled = True
            raise
        return 0

    monkeypatch.setattr(scheduler, "purge_shadow", never_ending)
    await h.run()  # returns (no hang) although the purge never ends
    assert cancelled and h.ticks == 2


# ---- stop is honoured by a hung tick or inline maintenance ----------------------------------


async def _stop_soon(stop: asyncio.Event, after: float) -> None:
    await asyncio.sleep(after)
    stop.set()


async def test_a_hung_tick_does_not_hold_the_stop(monkeypatch: pytest.MonkeyPatch) -> None:
    """SIGTERM only sets ``stop``: a tick stuck in the database is cancelled after the grace; that
    is not a tick failure and starts no maintenance."""
    h = Harness(monkeypatch, ticks=99)
    cancelled = False

    async def hung_tick(*a: Any, **kw: Any) -> int:
        nonlocal cancelled
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled = True
            raise
        return 0

    monkeypatch.setattr(scheduler, "tick", hung_tick)
    with capture_logs() as events:
        stopper = asyncio.create_task(_stop_soon(h.stop, 0.05))
        await asyncio.wait_for(
            scheduler.run_scheduler(
                None,
                cfg(ingest_shutdown_grace_s=0.05),
                stop=h.stop,
                clock=h.clock,  # type: ignore[arg-type]
            ),
            2,
        )
        await stopper
    assert cancelled and h.purges == 0 and h.purge_calls == 0
    assert not [e for e in events if e["event"] == "scheduler_tick_failed"]
    assert [e["reason"] for e in events if e["event"] == "scheduler_stopped"] == ["stop"]


async def test_once_with_a_hung_inline_maintenance_does_not_hold_the_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)
    cancelled = False

    async def hung_purge(engine: Any, days: int) -> int:
        nonlocal cancelled
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled = True
            raise
        return 0

    monkeypatch.setattr(scheduler, "purge_shadow", hung_purge)
    stopper = asyncio.create_task(_stop_soon(h.stop, 0.05))
    await h.run(once=True)  # returns, no error raised
    await stopper
    assert cancelled and h.ticks == 1 and h.purges == 0


async def test_once_does_not_start_the_inline_maintenance_once_stop_is_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=1)
    orig = h._tick

    async def tick(*a: Any, **kw: Any) -> int:
        n = await orig(*a, **kw)
        h.stop.set()  # the tick sets stop as it ends
        return n

    monkeypatch.setattr(scheduler, "tick", tick)
    await h.run(once=True)
    assert (h.ticks, h.purge_calls) == (1, 0)


async def test_a_tick_that_finishes_inside_the_grace_is_not_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)
    finished = False

    async def slow_tick(*a: Any, **kw: Any) -> int:
        nonlocal finished
        await asyncio.sleep(0.1)
        finished = True
        return 0

    monkeypatch.setattr(scheduler, "tick", slow_tick)
    stopper = asyncio.create_task(_stop_soon(h.stop, 0.02))
    await asyncio.wait_for(
        scheduler.run_scheduler(
            None,
            cfg(ingest_shutdown_grace_s=5),
            stop=h.stop,
            clock=h.clock,  # type: ignore[arg-type]
        ),
        2,
    )
    await stopper
    assert finished


async def test_cancelling_the_scheduler_cancels_a_tick_in_flight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)
    cancelled = False

    async def hung_tick(*a: Any, **kw: Any) -> int:
        nonlocal cancelled
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled = True
            raise
        return 0

    monkeypatch.setattr(scheduler, "tick", hung_tick)
    run = asyncio.create_task(scheduler.run_scheduler(None, cfg(), stop=h.stop, clock=h.clock))  # type: ignore[arg-type]
    await asyncio.sleep(0.02)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    assert cancelled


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
    assert events[0]["tick_s"] == TICK_S and events[0]["once"] is False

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
            return SimpleNamespace(one=lambda: (0, None, None), first=lambda: None)

    @asynccontextmanager
    async def tx(engine: Any, actor: str) -> AsyncIterator[Conn]:
        actors.append(actor)
        yield Conn()

    class Engine:
        def execution_options(self, **kw: Any) -> Any:
            raise AssertionError("nothing is due: no autocommit connection is needed")

    monkeypatch.setattr(scheduler, "transaction", tx)
    await scheduler.purge_shadow(Engine(), 30, "cli/jane")  # type: ignore[arg-type]
    await scheduler.purge_full_compare_seen(None, 10, "cli/jane")  # type: ignore[arg-type]
    await scheduler.purge_shadow(Engine(), 30)  # type: ignore[arg-type]
    assert actors == ["cli/jane", "cli/jane", "scheduler"]


# ---- stop vs. a stray cancel; re-cancels; nothing is left unretrieved -------------------------


def _fast_cfg(**kw: Any) -> Settings:
    """A lease of 0.2 s (below the validated minimum) so "one lease later" is a real sleep."""
    return cfg(**kw).model_copy(update={"ingest_lease_s": 0.2})


async def _run(h: Harness, settings: Settings, limit: float = 3, **kw: Any) -> None:
    await asyncio.wait_for(
        scheduler.run_scheduler(None, settings, stop=h.stop, clock=h.clock, **kw),  # type: ignore[arg-type]
        limit,
    )


@pytest.mark.parametrize("once", [False, True])
async def test_a_stray_cancel_of_a_tick_with_stop_unset_propagates(
    monkeypatch: pytest.MonkeyPatch, once: bool
) -> None:
    """Only a tick WE cancelled for stop is "stopped": any other cancel is not a clean exit (before:
    ``--once`` reported success with the purges not done)."""
    h = Harness(monkeypatch, ticks=99)

    async def cancelled_tick(*a: Any, **kw: Any) -> int:
        raise asyncio.CancelledError

    monkeypatch.setattr(scheduler, "tick", cancelled_tick)
    with capture_logs() as events, pytest.raises(asyncio.CancelledError):
        await _run(h, cfg(), once=once)
    assert h.purge_calls == 0
    assert [e["reason"] for e in events if e["event"] == "scheduler_stopped"] == ["cancelled"]


async def test_a_stray_cancel_of_the_inline_maintenance_with_stop_unset_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)

    async def cancelled_purge(engine: Any, days: int) -> int:
        raise asyncio.CancelledError

    monkeypatch.setattr(scheduler, "purge_shadow", cancelled_purge)
    with pytest.raises(asyncio.CancelledError):
        await _run(h, cfg(), once=True)


async def test_no_maintenance_starts_when_stop_is_set_during_a_tick_that_ends_in_the_grace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)

    async def tick(*a: Any, **kw: Any) -> int:
        h.stop.set()  # stop arrives mid-tick; the tick still finishes inside its grace
        await asyncio.sleep(0.01)
        return 0

    monkeypatch.setattr(scheduler, "tick", tick)
    await _run(h, cfg(ingest_shutdown_grace_s=5))
    assert h.purge_calls == 0  # before: started (and cancelled) by a sleep(0)


@pytest.mark.parametrize("once", [False, True])
async def test_a_tick_cancelled_for_stop_whose_cancel_surfaces_as_an_error_is_not_a_failure(
    monkeypatch: pytest.MonkeyPatch, once: bool
) -> None:
    import gc

    h = Harness(monkeypatch, ticks=99)

    async def tick(*a: Any, **kw: Any) -> int:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            raise RuntimeError("canary-secret") from None  # the close failed during the cancel
        return 0

    monkeypatch.setattr(scheduler, "tick", tick)
    handled: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda loop, ctx: handled.append(ctx))
    try:
        stopper = asyncio.create_task(_stop_soon(h.stop, 0.03))
        with capture_logs() as events:
            await _run(h, cfg(ingest_shutdown_grace_s=0.01), once=once)  # no error raised
        await stopper
        gc.collect()
        await asyncio.sleep(0)
    finally:
        asyncio.get_running_loop().set_exception_handler(None)
    assert not [e for e in events if e["event"] == "scheduler_tick_failed"]
    assert h.purge_calls == 0 and handled == []  # nothing "never retrieved"


async def test_a_tick_whose_close_swallows_the_cancel_is_cancelled_again_each_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)
    cancels = [0]

    async def tick(*a: Any, **kw: Any) -> int:
        while True:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancels[0] += 1
                if cancels[0] >= 3:
                    raise

    monkeypatch.setattr(scheduler, "tick", tick)
    stopper = asyncio.create_task(_stop_soon(h.stop, 0.02))
    await _run(h, _fast_cfg(ingest_shutdown_grace_s=0.01))  # before: never ends
    await stopper
    assert cancels[0] == 3  # the cancel for stop, then one more each lease


async def test_cancelling_the_scheduler_twice_reaches_the_tick_and_waits_for_it_to_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)
    cancels = [0]
    ended = [False]

    async def tick(*a: Any, **kw: Any) -> int:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancels[0] += 1
            try:
                await asyncio.sleep(0.1)  # the close takes a while: the second cancel cuts it
            except asyncio.CancelledError:
                cancels[0] += 1
                raise
            raise
        finally:
            ended[0] = True
        return 0

    monkeypatch.setattr(scheduler, "tick", tick)
    run = asyncio.create_task(
        scheduler.run_scheduler(None, _fast_cfg(), stop=h.stop, clock=h.clock)  # type: ignore[arg-type]
    )
    await asyncio.sleep(0.02)
    run.cancel()
    await asyncio.sleep(0.02)
    run.cancel()  # a second cancel meanwhile is forwarded to the tick, not left behind
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run, 3)
    assert cancels[0] == 2 and ended[0]  # the tick has ended by the time the scheduler returns


async def test_a_background_maintenance_that_swallows_the_cancel_is_cancelled_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=2)
    cancels = [0]

    async def stubborn(engine: Any, days: int) -> int:
        while True:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancels[0] += 1
                if cancels[0] >= 3:
                    raise

    monkeypatch.setattr(scheduler, "purge_shadow", stubborn)
    # Two swallowed cancels: a wait that cancels once more at its timeout (``wait_for``) and then
    # waits for ever is not enough, the cancel must be repeated each lease.
    await _run(h, _fast_cfg())
    assert cancels[0] == 3


async def test_an_inline_maintenance_that_swallows_the_cancel_is_cancelled_again_each_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(monkeypatch, ticks=99)
    cancels = [0]

    async def stubborn(engine: Any, days: int) -> int:
        while True:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancels[0] += 1
                if cancels[0] >= 2:
                    raise

    monkeypatch.setattr(scheduler, "purge_shadow", stubborn)
    stopper = asyncio.create_task(_stop_soon(h.stop, 0.02))
    await _run(h, _fast_cfg(), once=True)  # no grace for maintenance: cancelled, then each lease
    await stopper
    assert cancels[0] == 2


@pytest.mark.parametrize("sleeps", range(5))
async def test_a_tick_that_fails_as_the_scheduler_is_cancelled_leaves_nothing_unretrieved(
    monkeypatch: pytest.MonkeyPatch, sleeps: int
) -> None:
    """The caller's cancel and the tick's failure in the same loop pass (0 to 4 steps apart): the
    failure is retrieved anyway, asyncio never reports it (its text would reach the log raw)."""
    import gc

    h = Harness(monkeypatch, ticks=99)
    go = asyncio.Event()
    calls = [0]

    async def tick(*a: Any, **kw: Any) -> int:
        calls[0] += 1
        if calls[0] > 1:
            await asyncio.Event().wait()
        await go.wait()
        raise RuntimeError("canary-secret")

    monkeypatch.setattr(scheduler, "tick", tick)
    handled: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda loop, ctx: handled.append(ctx))
    try:
        run = asyncio.create_task(
            scheduler.run_scheduler(None, cfg(), stop=h.stop, clock=h.clock)  # type: ignore[arg-type]
        )
        await asyncio.sleep(0.02)  # the tick waits for ``go``
        go.set()
        for _ in range(sleeps):
            await asyncio.sleep(0)
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, 2)
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(None)
    assert handled == []


async def test_a_hung_tick_is_cut_off_and_the_next_one_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tick stuck on a dead connection is bounded (``_tick_bound_s``): it is a failed tick
    (logged, the loop goes on), not an endless wait that stops all scheduling."""
    h = Harness(monkeypatch, ticks=1)
    calls = 0
    monkeypatch.setattr(scheduler, "_tick_bound_s", lambda settings: 0.05)

    async def tick(*a: Any, **kw: Any) -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.sleep(30)
        return await h._tick(*a, **kw)

    monkeypatch.setattr(scheduler, "tick", tick)
    with capture_logs() as events:
        await h.run()
    assert calls == 2 and h.ticks == 1
    (failed,) = [e for e in events if e["event"] == "scheduler_tick_failed"]
    assert failed["error_type"] == "TimeoutError"


async def test_one_busy_feed_does_not_stop_the_others_in_the_tick(db: FakeJobDB) -> None:
    from cem.ingestion.errors import JobBusyError

    db.feeds = [feed("account"), feed("deal")]
    db.fail_ops["enqueue"] = JobBusyError("busy")  # raised once: the first feed's enqueue
    with capture_logs() as events:
        n = await scheduler.tick(None, cfg(), NOW)  # type: ignore[arg-type]
    assert n == 1 and [e["entity"] for e in db.enqueued] == ["deal"]
    assert (
        db.enqueued[0]["lock_tries"] == 1
    )  # one lock try per feed: the next tick retries a busy one
    (busy,) = [e for e in events if e["event"] == "feed_enqueue_busy"]
    assert busy["entity"] == "account" and busy["log_level"] == "warning"


def test_the_tick_bound_is_a_lease_but_at_least_a_minute() -> None:
    assert scheduler._tick_bound_s(cfg(ingest_lease_s=5, ingest_heartbeat_s=1)) == 60
    assert scheduler._tick_bound_s(cfg(ingest_lease_s=300)) == 300


# ---- late feeds -----------------------------------------------------------------------------


def late_row(entity: str, health: str = "late", overdue: timedelta | None = HOUR) -> Any:
    return SimpleNamespace(source_system="sf", entity=entity, health=health, overdue_by=overdue)


def _events(logs: list[dict[str, Any]], *names: str) -> list[dict[str, Any]]:
    return [e for e in logs if e["event"] in names]


_TRANSITIONS = ("feed_late", "feed_recovered", "feed_left_late")


async def _report(late: dict[tuple[str, str], str]) -> None:
    await scheduler.report_late_feeds(None, late)  # type: ignore[arg-type]


async def test_a_feed_entering_the_late_set_is_logged_once_at_error(db: FakeJobDB) -> None:
    late: dict[tuple[str, str], str] = {}
    db.late_rows = [late_row("account", "late", 2 * HOUR), late_row("deal", "never_loaded", None)]  # type: ignore[attr-defined]
    with capture_logs() as logs:
        await _report(late)
        await _report(late)
    events = _events(logs, *_TRANSITIONS)
    assert [
        (e["event"], e["log_level"], e["entity"], e["state"], e["overdue_s"]) for e in events
    ] == [
        ("feed_late", "error", "account", "late", 7200),
        ("feed_late", "error", "deal", "never_loaded", None),
    ]
    assert all(e["source_system"] == "sf" and e["error_code"] == "feed_late" for e in events)


async def test_a_genuinely_recovered_feed_is_logged_once_at_info(db: FakeJobDB) -> None:
    late: dict[tuple[str, str], str] = {("sf", "account"): "failing"}
    db.health = {"account": "healthy"}  # type: ignore[attr-defined]
    with capture_logs() as logs:
        await _report(late)
        await _report(late)
    [event] = _events(logs, *_TRANSITIONS)
    assert (event["event"], event["log_level"], event["entity"], event["last_state"]) == (
        "feed_recovered", "info", "account", "failing",
    )  # fmt: skip
    assert late == {}


@pytest.mark.parametrize("state", ["paused", "retired"])
async def test_a_feed_paused_or_retired_while_late_is_not_recovered(
    db: FakeJobDB, state: str
) -> None:
    late: dict[tuple[str, str], str] = {("sf", "account"): "late"}
    db.health = {"account": state}  # type: ignore[attr-defined]
    with capture_logs() as logs:
        await _report(late)
    [event] = _events(logs, *_TRANSITIONS)
    assert (event["event"], event["log_level"], event["state"], event["last_state"]) == (
        "feed_left_late", "info", state, "late",
    )  # fmt: skip


async def test_an_unreadable_state_is_reported_unknown_not_recovered(db: FakeJobDB) -> None:
    late: dict[tuple[str, str], str] = {("sf", "account"): "late"}
    db.health_error = RuntimeError("secret-value")  # type: ignore[attr-defined]
    with capture_logs() as logs:
        await _report(late)
    [event] = _events(logs, *_TRANSITIONS)
    assert event["event"] == "feed_left_late" and event["state"] == "unknown"
    assert "secret-value" not in str(logs) and late == {}


async def test_a_state_change_inside_the_late_set_is_not_a_transition(db: FakeJobDB) -> None:
    late: dict[tuple[str, str], str] = {}
    db.late_rows = [late_row("account", "late")]  # type: ignore[attr-defined]
    await _report(late)
    db.late_rows = [late_row("account", "failing")]  # type: ignore[attr-defined]
    with capture_logs() as logs:
        await _report(late)
    assert _events(logs, *_TRANSITIONS) == []
    assert late == {("sf", "account"): "failing"}


async def test_a_failed_late_read_is_logged_and_does_not_break_the_tick(db: FakeJobDB) -> None:
    db.feeds = [feed("account")]
    late: dict[tuple[str, str], str] = {("sf", "deal"): "late"}
    db.late_error = RuntimeError("secret-value")  # type: ignore[attr-defined]
    with capture_logs() as logs:
        await _report(late)
        n = await scheduler._bounded_tick(None, cfg(), NOW, set())  # type: ignore[arg-type]
    assert n == 1  # the feed was still enqueued
    [event] = _events(logs, "feed_late_check_failed")
    assert event["log_level"] == "warning" and event["error_code"] == "feed_late_check_failed"
    assert "secret-value" not in str(logs)
    assert late == {("sf", "deal"): "late"}  # unchanged: no false recovery
    assert _events(logs, "feed_recovered", "feed_left_late") == []


async def test_a_hanging_late_read_times_out_and_does_not_fail_a_tick(
    db: FakeJobDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def hang(conn: Any) -> list[Any]:
        await asyncio.sleep(60)
        return []

    monkeypatch.setattr(scheduler, "list_late_feeds", hang)
    monkeypatch.setattr(scheduler, "LATE_CHECK_TIMEOUT_S", 0.05)
    db.feeds = [feed("account")]
    late: dict[tuple[str, str], str] = {}
    with capture_logs() as logs:
        assert await scheduler._bounded_tick(None, cfg(), NOW, set()) == 1  # type: ignore[arg-type]
        await _report(late)
    assert _events(logs, "scheduler_tick_failed") == []
    [event] = _events(logs, "feed_late_check_failed")
    assert event["error_type"] == "TimeoutError"


async def test_the_late_check_runs_first_at_start_then_once_per_interval(db: FakeJobDB) -> None:
    watch = scheduler.LateWatch()
    settings = cfg(ingest_late_check_interval_s=300)
    reads = 0
    real = scheduler.report_late_feeds

    async def counting(engine: Any, late: Any) -> None:
        nonlocal reads
        reads += 1
        await real(engine, late)

    scheduler.report_late_feeds, saved = counting, scheduler.report_late_feeds  # type: ignore[assignment]
    try:
        for seconds in (0, 30, 299, 300, 301, 599, 600):
            await scheduler.maybe_report_late_feeds(
                None,
                settings,
                watch,
                float(seconds),
            )
    finally:
        scheduler.report_late_feeds = saved  # type: ignore[assignment]
    assert reads == 3  # at 0, 300 and 600


async def test_an_interval_of_zero_disables_the_late_check(db: FakeJobDB) -> None:
    db.late_rows = [late_row("account")]  # type: ignore[attr-defined]
    watch = scheduler.LateWatch()
    with capture_logs() as logs:
        await scheduler.maybe_report_late_feeds(
            None,
            cfg(ingest_late_check_interval_s=0),
            watch,
            NOW,  # type: ignore[arg-type]
        )
    assert _events(logs, *_TRANSITIONS, "feed_late_check_failed") == [] and watch.last_run is None


async def test_the_loop_runs_the_late_check_once_in_once_mode(
    db: FakeJobDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def no_maintenance(engine: Any, settings: Any) -> None:
        return None

    monkeypatch.setattr(scheduler, "run_maintenance", no_maintenance)
    db.late_rows = [late_row("account")]  # type: ignore[attr-defined]
    with capture_logs() as logs:
        await scheduler.run_scheduler(None, cfg(), once=True)  # type: ignore[arg-type]
    assert len(_events(logs, "feed_late")) == 1


async def test_the_loop_keeps_one_late_memory_across_ticks(db: FakeJobDB) -> None:
    db.late_rows = [late_row("account")]  # type: ignore[attr-defined]
    stop = asyncio.Event()
    with capture_logs() as logs:
        task = asyncio.ensure_future(scheduler.run_scheduler(None, cfg(), stop=stop))  # type: ignore[arg-type]
        await asyncio.sleep(0.05)
        stop.set()
        await task
    assert len(_events(logs, "feed_late")) == 1


async def test_a_late_check_that_fails_outside_the_read_does_not_stop_the_loop(
    db: FakeJobDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    # the read succeeds; the logging after it blows up (overdue_by is not a timedelta)
    db.late_rows = [late_row("account", overdue="not-a-timedelta")]  # type: ignore[attr-defined,arg-type]
    stop = asyncio.Event()
    ticks = 0
    real = scheduler.tick

    async def counting(*a: Any, **kw: Any) -> int:
        nonlocal ticks
        ticks += 1
        return await real(*a, **kw)

    monkeypatch.setattr(scheduler, "tick", counting)
    with capture_logs() as logs:
        await scheduler.run_scheduler(  # type: ignore[arg-type]
            None,
            Settings(_env_file=None, ingest_scheduler_tick_s=0.01),  # type: ignore[call-arg]
            once=False,
            stop=_stop_after(stop, 0.1),
        )
    assert ticks >= 2
    assert _events(logs, "feed_late_check_failed")
    assert _events(logs, "scheduler_stopped")[0]["reason"] == "stop"


def _stop_after(stop: asyncio.Event, seconds: float) -> asyncio.Event:
    asyncio.get_running_loop().call_later(seconds, stop.set)
    return stop


async def test_a_backwards_wall_clock_does_not_silence_the_check(db: FakeJobDB) -> None:
    # cadence is monotonic seconds, passed by the loop from time.monotonic(): a step of the wall
    # clock never reaches it; two calls a full interval apart on that clock both run
    watch = scheduler.LateWatch()
    settings = cfg(ingest_late_check_interval_s=10)
    await scheduler.maybe_report_late_feeds(None, settings, watch, 100.0)  # type: ignore[arg-type]
    await scheduler.maybe_report_late_feeds(None, settings, watch, 110.0)  # type: ignore[arg-type]
    assert watch.last_run == 110.0


async def test_a_failed_health_reread_is_logged_besides_the_unknown_states(db: FakeJobDB) -> None:
    late: dict[tuple[str, str], str] = {("sf", "account"): "late", ("sf", "deal"): "late"}
    db.health_error = RuntimeError("secret-value")  # type: ignore[attr-defined]
    with capture_logs() as logs:
        await _report(late)
    [failed] = _events(logs, "feed_late_check_failed")
    assert failed["log_level"] == "warning" and failed["check"] == "health_reread"
    assert [e["state"] for e in _events(logs, "feed_left_late")] == ["unknown", "unknown"]
    assert "secret-value" not in str(logs)
