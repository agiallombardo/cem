"""Failure isolation and pacing of the rollup pass and loop (no database: ``rollup_table`` is replaced)."""

from __future__ import annotations

import asyncio
from datetime import date
from typing import Any

import psycopg
import pytest

from cem.config import Settings
from cem.summary import rollup
from cem.summary.rollup import RollupFailedError, TableResult, rollup_loop, rollup_pass


def _settings(**kw: Any) -> Settings:
    return Settings(_env_file=None, **kw)


def _result(
    name: str,
    cut: int | None = None,
    gaps_left: int = 0,
    targets_left: int = 0,
    **kw: Any,
) -> TableResult:
    first_cut = date(2026, 12, cut) if cut else None
    return TableResult(
        name,
        1,
        1,
        0,
        1,
        cut is not None,
        first_cut,
        gaps_left,
        kw.pop("built", 0),
        targets_left,
        **kw,
    )


async def test_one_failing_table_does_not_skip_the_others_and_is_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    async def fake(engine: Any, settings: Any, spec: Any, today: date, starts: Any = None) -> Any:
        seen.append(spec.name)
        if spec.name == "ticket_daily":
            raise OSError("boom")
        return _result(spec.name)

    monkeypatch.setattr(rollup, "rollup_table", fake)
    with pytest.raises(RollupFailedError) as info:
        await rollup_pass(None, _settings())  # type: ignore[arg-type]
    assert seen == ["ticket_daily", "alert_daily", "alert_step_daily"]
    assert info.value.tables == ["ticket_daily"]


async def test_loop_survives_a_failing_pass_and_pauses_briefly_after_a_capped_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    stop = asyncio.Event()
    waits: list[float] = []

    async def fake(engine: Any, settings: Any, spec: Any, today: date, starts: Any = None) -> Any:
        nonlocal calls
        calls += 1
        if calls <= 3:  # the whole first pass fails
            raise OSError("down")
        if calls == 4:
            return _result(spec.name, cut=5)
        stop.set()
        return _result(spec.name)

    real_wait_for = asyncio.wait_for

    async def spy(aw: Any, secs: float) -> Any:
        waits.append(secs)
        return await real_wait_for(aw, 0.001)

    monkeypatch.setattr(rollup, "rollup_table", fake)
    monkeypatch.setattr(rollup.asyncio, "wait_for", spy)
    await rollup_loop(None, _settings(rollup_interval_s=3600), stop)  # type: ignore[arg-type]
    assert waits[0] == 3600  # failed pass: the normal interval, and the loop went on
    assert waits[1] == rollup.CAPPED_PAUSE_S  # capped pass: a short pause


async def _loop_waits(
    monkeypatch: pytest.MonkeyPatch, plan: list[dict[str, Any]], **kw: Any
) -> list[float]:
    """Run the loop over ``plan`` (one dict per pass: table -> int first_cut day, None, or an
    exception); return the pause chosen after each pass."""
    stop = asyncio.Event()
    waits: list[float] = []
    state = {"pass": 0, "seen": 0}

    async def fake(engine: Any, settings: Any, spec: Any, today: date, starts: Any = None) -> Any:
        step = plan[state["pass"]]
        outcome = step[spec.name]
        state["seen"] += 1
        if state["seen"] == len(TABLES_ORDER):
            state["seen"] = 0
            state["pass"] += 1
            if state["pass"] == len(plan):
                stop.set()
        if isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, dict):  # keyword arguments of _result (identity-target traces)
            return _result(spec.name, **outcome)
        if isinstance(outcome, tuple):  # (first_cut day, gaps_left[, targets_left])
            return _result(spec.name, *outcome)
        return _result(spec.name, outcome)

    real_wait_for = asyncio.wait_for

    async def spy(aw: Any, secs: float) -> Any:
        waits.append(secs)
        return await real_wait_for(aw, 0.001)

    monkeypatch.setattr(rollup, "rollup_table", fake)
    monkeypatch.setattr(rollup.asyncio, "wait_for", spy)
    await rollup_loop(None, _settings(rollup_interval_s=3600, **kw), stop)  # type: ignore[arg-type]
    return waits


TABLES_ORDER = ("ticket_daily", "alert_daily", "alert_step_daily")


def _pass(**kw: Any) -> dict[str, Any]:
    return {t: kw.get(t) for t in TABLES_ORDER}


async def test_progress_of_a_capped_table_gives_the_short_pause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waits = await _loop_waits(
        monkeypatch,
        [_pass(ticket_daily=3), _pass(ticket_daily=6), _pass()],
    )
    assert waits == [rollup.CAPPED_PAUSE_S, rollup.CAPPED_PAUSE_S, 3600]


async def test_a_capped_table_that_stands_still_gets_the_full_interval_and_a_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    waits = await _loop_waits(monkeypatch, [_pass(ticket_daily=3)] * 5)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600, 3600]  # the first pass was news
    assert events == [
        ("rollup_not_converging", {"table": "ticket_daily", "passes": 3}),
        ("rollup_not_converging", {"table": "ticket_daily", "passes": 4}),
    ]


async def test_fewer_gaps_left_is_progress_even_when_first_cut_stands_still(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [_pass(ticket_daily=(3, g)) for g in (90, 60, 30, 10)] + [_pass()]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4 + [3600]
    assert events == []


async def test_equal_first_cut_and_gaps_left_is_still_stalled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    waits = await _loop_waits(monkeypatch, [_pass(ticket_daily=(3, 50))] * 4)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600]
    assert events == [("rollup_not_converging", {"table": "ticket_daily", "passes": 3})]


async def test_targets_left_falling_is_progress_and_a_new_backlog_counts_as_news(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [_pass(ticket_daily=(None, 0, t)) for t in (5, 3, 1)] + [_pass()]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 3 + [3600]
    assert events == []


async def test_targets_left_standing_still_with_nothing_built_or_finished_is_stalled_and_warned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    waits = await _loop_waits(monkeypatch, [_pass(ticket_daily=(None, 0, 2))] * 4)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600]
    assert events == [("rollup_not_converging", {"table": "ticket_daily", "passes": 3})]


def _targets(**kw: Any) -> dict[str, Any]:
    """One pass of identity-target work on ticket_daily: _result keyword arguments."""
    kw.setdefault("targets_left", 1)
    return _pass(ticket_daily=kw)


async def test_one_target_larger_than_the_budget_is_progress_while_its_continuation_moves_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trace (a): one target needs 3 passes; targets_left stays 1 but every pass builds a full budget and the
    continuation starts later."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [_targets(built=2000, continuation=(7, date(2026, 12, d))) for d in (3, 6, 9, 12)] + [
        _pass()
    ]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4 + [3600]
    assert events == []


async def test_five_oversized_targets_in_turn_are_progress_while_the_queue_head_moves_later(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trace (b): budget 2000, 5 identities of 2500 days: passes 1-4 each build 2000 days of a different one,
    targets_left is 5 each time; the oldest waiting row moves 2, 3, 4, 5."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [
        _targets(
            targets_left=5, built=2000, queue_head=head, continuation=(head - 1, date(2026, 12, 2))
        )
        for head in (2, 3, 4, 5)
    ] + [_pass()]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4 + [3600]
    assert events == []


async def test_a_persistently_failing_oldest_target_does_not_hide_the_others_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B6-1 trace: budget 2000, F (the oldest queue row) fails its first day every pass, B..E need 2500 days
    each. Each pass builds a full budget of a different identity; the head F never counts (the table result
    carries the oldest row of an unreached target), so it moves 3, 4, 5, 6 and the passes are progress."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [
        _targets(
            targets_left=5,
            built=2000,
            queue_head=head,
            continuation=(head - 1, date(2026, 12, 2)),
            failures=(OSError("F"),),
        )
        for head in (3, 4, 5, 6)
    ] + [_pass()]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4 + [3600]
    assert events == []


async def test_steady_arrivals_while_the_queue_serves_its_head_are_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trace (c): new targets arrive as fast as the head is served (targets_left flat), no target finishes
    in one pass, and the oldest waiting row moves later every pass."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [_targets(targets_left=4, built=500, queue_head=h) for h in (10, 11, 12, 13)] + [_pass()]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4 + [3600]
    assert events == []


async def test_a_finished_target_is_progress_even_when_targets_left_does_not_fall(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waits = await _loop_waits(
        monkeypatch, [_targets(targets_left=3, targets_finished=1)] * 3 + [_pass()]
    )
    assert waits == [rollup.CAPPED_PAUSE_S] * 3 + [3600]


async def test_a_churning_target_whose_continuation_goes_back_every_pass_is_stalled_and_warned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Days are built each pass but the same ones again: the continuation does not move later, no target
    finishes and the queue head stands still, so it is not converging."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    still = _targets(built=2000, continuation=(7, date(2026, 12, 3)))
    waits = await _loop_waits(monkeypatch, [still] * 4)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600]
    assert events == [("rollup_not_converging", {"table": "ticket_daily", "passes": 3})]


async def test_targets_left_resets_the_stall_count_when_the_work_is_done(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    still = _pass(ticket_daily=(None, 0, 2))
    waits = await _loop_waits(monkeypatch, [still, still, still, _pass(), still, still])
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600, rollup.CAPPED_PAUSE_S, 3600]
    assert events == []  # without the reset the fifth pass would be the third stalled one


async def test_a_failing_table_does_not_block_another_tables_short_pause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waits = await _loop_waits(monkeypatch, [_pass(ticket_daily=OSError("down"), alert_daily=3)])
    assert waits == [rollup.CAPPED_PAUSE_S]


async def test_a_failing_table_that_was_stuck_does_not_get_the_short_pause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waits = await _loop_waits(
        monkeypatch,
        [_pass(alert_daily=3), _pass(ticket_daily=OSError("down"), alert_daily=3)],
    )
    assert waits == [rollup.CAPPED_PAUSE_S, 3600]


async def test_failures_are_chained_and_carry_every_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, second = OSError("one"), ValueError("two")

    async def fake(engine: Any, settings: Any, spec: Any, today: date, starts: Any = None) -> Any:
        if spec.name == "ticket_daily":
            raise first
        if spec.name == "alert_daily":
            raise second
        return _result(spec.name)

    monkeypatch.setattr(rollup, "rollup_table", fake)
    with pytest.raises(RollupFailedError) as info:
        await rollup_pass(None, _settings())  # type: ignore[arg-type]
    assert info.value.__cause__ is first
    assert info.value.causes == [first, second]
    assert info.value.tables == ["ticket_daily", "alert_daily"]


async def test_advancing_unreached_targets_is_progress_even_when_nothing_else_moves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waits = await _loop_waits(
        monkeypatch,
        [_targets(targets_left=3, targets_advanced=3, crossover_days=97)] * 2 + [_pass()],
    )
    assert waits == [rollup.CAPPED_PAUSE_S] * 2 + [3600]


async def test_a_pass_that_only_claims_zero_day_targets_is_not_progress_for_a_churning_split(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The split target's continuation goes back to the same day every pass; targets with no day to build are
    claimed along the way (targets_finished stays 0 for them), so the table is stalled and warned about."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    still = _targets(built=2000, continuation=(7, date(2026, 12, 3)), targets_finished=0)
    waits = await _loop_waits(monkeypatch, [still] * 4)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600]
    assert events == [("rollup_not_converging", {"table": "ticket_daily", "passes": 3})]


async def test_the_partial_result_of_a_table_with_failed_targets_feeds_the_pause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop = asyncio.Event()
    waits: list[float] = []

    async def fake(engine: Any, settings: Any, spec: Any, today: date, starts: Any = None) -> Any:
        if spec.name != "ticket_daily":
            return _result(spec.name)
        stop.set()
        return _result(
            spec.name, targets_left=2, built=40, targets_finished=1, failures=(ValueError("t"),)
        )

    real_wait_for = asyncio.wait_for

    async def spy(aw: Any, secs: float) -> Any:
        waits.append(secs)
        return await real_wait_for(aw, 0.001)

    monkeypatch.setattr(rollup, "rollup_table", fake)
    monkeypatch.setattr(rollup.asyncio, "wait_for", spy)
    await rollup_loop(None, _settings(rollup_interval_s=3600), stop)  # type: ignore[arg-type]
    assert waits == [rollup.CAPPED_PAUSE_S]  # the table failed, its finished target still counted


async def test_a_table_with_failed_targets_makes_the_pass_fail_but_keeps_its_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    boom = ValueError("one target")

    async def fake(engine: Any, settings: Any, spec: Any, today: date, starts: Any = None) -> Any:
        return _result(spec.name, failures=(boom,) if spec.name == "ticket_daily" else ())

    monkeypatch.setattr(rollup, "rollup_table", fake)
    results, failed = await rollup._run_pass(None, _settings(), None, date(2026, 12, 18))  # type: ignore[arg-type]
    assert [r.table for r in results] == ["ticket_daily", "alert_daily", "alert_step_daily"]
    assert failed == [("ticket_daily", boom)]
    with pytest.raises(RollupFailedError) as info:
        await rollup_pass(None, _settings())  # type: ignore[arg-type]
    assert info.value.causes == [boom]


def _db_error(cls: type, sqlstate: str | None) -> Exception:
    from sqlalchemy.exc import OperationalError

    inner = cls("x")
    if sqlstate is not None:
        inner.sqlstate = sqlstate  # type: ignore[attr-defined]
    return OperationalError("stmt", {}, inner)


@pytest.mark.parametrize("sqlstate", ["57014", "55P03", "40P01", "40001"])
def test_timeouts_locks_deadlocks_and_serialization_failures_are_a_targets_failure(
    sqlstate: str,
) -> None:
    import psycopg

    exc = _db_error(psycopg.OperationalError, sqlstate)
    assert rollup._is_target_failure(exc)
    # only a lock timeout, a deadlock or a serialization failure is worth a rerun; a statement timeout is not
    assert rollup._is_transient(exc) == (sqlstate != "57014")


@pytest.mark.parametrize("sqlstate", ["53200", "53400", "54000", "54001"])
def test_resource_limits_are_one_days_failure_and_never_retried(sqlstate: str) -> None:
    import psycopg

    exc = _db_error(psycopg.OperationalError, sqlstate)
    assert rollup._is_target_failure(exc) and not rollup._is_transient(exc)


def test_disk_full_and_an_admin_shutdown_still_abort_the_table() -> None:
    import psycopg

    for sqlstate in ("53100", "57P01"):
        assert not rollup._is_target_failure(_db_error(psycopg.OperationalError, sqlstate))


def test_a_lost_connection_aborts_the_table_and_a_statement_error_is_a_targets_failure() -> None:
    import psycopg

    assert not rollup._is_target_failure(_db_error(psycopg.OperationalError, None))
    assert not rollup._is_target_failure(_db_error(psycopg.OperationalError, "08006"))
    assert rollup._is_target_failure(ValueError("bad data"))
    assert not rollup._is_transient(ValueError("bad data"))


async def test_the_same_split_continuation_three_passes_in_a_row_is_warned_even_when_others_finish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Other targets finish (real progress, short pause) while the split target's continuation comes back to the
    same (identity, day) every pass: it is a churn, so the warning names it."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    still = _targets(built=2000, continuation=(7, date(2026, 12, 3)), targets_finished=2)
    waits = await _loop_waits(monkeypatch, [still] * 4)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4
    assert [(e, kw["passes"], kw["split_identity_id"]) for e, kw in events] == [
        ("rollup_not_converging", 3, 7),
        ("rollup_not_converging", 4, 7),
    ]


async def test_a_split_continuation_that_moves_on_is_not_a_repeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [_targets(built=2000, continuation=(7, date(2026, 12, d))) for d in (3, 3, 4, 4, 5)]
    await _loop_waits(monkeypatch, [*plan, _pass()])
    assert events == []


def _fake_full_day_build(
    monkeypatch: pytest.MonkeyPatch, fail: dict[date, Exception]
) -> tuple[list[str], list[date]]:
    """Patch the day build to raise ``fail[day]``; returns the logged error events and the days marked failed."""
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def fake_tx(engine: Any, actor: str, **kw: Any) -> Any:
        yield "conn"

    async def fake_build(conn: Any, spec: Any, day: date) -> int:
        if day in fail:
            raise fail[day]
        return 2

    errors: list[str] = []
    marked: list[date] = []

    async def fake_mark(engine: Any, spec: Any, day: date, seen: Any) -> None:
        marked.append(day)

    monkeypatch.setattr(rollup, "transaction", fake_tx)
    monkeypatch.setattr(rollup, "_build_day", fake_build)
    monkeypatch.setattr(rollup, "_mark_failed", fake_mark)
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: errors.append(event))
    return errors, marked


async def test_a_failing_full_day_is_skipped_and_the_other_days_still_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One old day that always fails must not stop yesterday (built after it): it is logged, kept as a failure,
    recorded as building and left out of the built days; a lost connection still aborts."""
    errors, marked = _fake_full_day_build(monkeypatch, {date(2026, 12, 5): ValueError("boom")})
    failures: list[Exception] = []
    days = [date(2026, 12, 5), date(2026, 12, 8), date(2026, 12, 9)]
    spec = rollup.TABLES["ticket_daily"]
    rows, built, failed, untried = await rollup._build_full_days(
        None, _settings(), spec, days, failures, {}
    )  # type: ignore[arg-type]
    assert (rows, built, failed, untried) == (4, days[1:], days[:1], [])
    assert errors == ["rollup_day_failed"] and len(failures) == 1
    assert marked == days[:1]

    async def gone(conn: Any, spec: Any, day: date) -> int:
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(rollup, "_build_day", gone)
    with pytest.raises(psycopg.OperationalError):
        await rollup._build_full_days(None, _settings(), spec, days, [], {})  # type: ignore[arg-type]


async def test_two_failed_days_in_a_row_stop_the_full_builds_without_raising(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P12-1: the second failure in a row ends the day builds (each failed day is marked, nothing after them is
    tried or marked) and returns the untried days instead of raising, so the caller decides what else runs; a
    day built in between resets the count."""
    boom = ValueError("boom")
    days = [date(2026, 12, d) for d in range(5, 10)]
    spec = rollup.TABLES["ticket_daily"]
    _errors, marked = _fake_full_day_build(
        monkeypatch, {days[0]: boom, days[1]: boom, days[2]: boom}
    )
    _rows, built, failed, untried = await rollup._build_full_days(
        None, _settings(), spec, days, [], {}
    )  # type: ignore[arg-type]
    assert (built, failed, untried) == ([], days[:2], days[2:]) and marked == days[:2]

    _errors, marked = _fake_full_day_build(
        monkeypatch, {days[0]: boom, days[2]: boom, days[4]: boom}
    )
    _rows, built, failed, untried = await rollup._build_full_days(
        None, _settings(), spec, days, [], {}
    )  # type: ignore[arg-type]
    assert failed == marked == [days[0], days[2], days[4]] and built == [days[1], days[3]]
    assert untried == []


def test_the_build_order_puts_the_newest_and_the_oldest_first_and_the_retries_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P12-1: yesterday first, the oldest day second (it always gets a day_state row, so the start keeps every
    untried day), the rest newest first, then the days waiting for a retry in random order."""
    d = [date(2026, 12, n) for n in range(1, 10)]
    monkeypatch.setattr(rollup.random, "shuffle", lambda xs: xs.reverse())
    order = rollup.order_days(d, {d[2], d[3], d[8]})
    assert order == [d[7], d[0], d[6], d[5], d[4], d[1], d[8], d[3], d[2]]
    assert rollup.order_days([d[3], d[4]], set()) == [d[4], d[3]]
    assert rollup.order_days([], set()) == []


def test_what_holds_the_rest_of_a_tables_pass() -> None:
    """P12-1: untried days that had not failed before hold (their work would be claimed unbuilt), and so does
    a build in which every day tried failed (systemic); untried days already waiting for a retry do not."""
    d = [date(2026, 12, n) for n in range(1, 10)]
    spec = rollup.TABLES["ticket_daily"]
    assert rollup._held(spec, [d[8]], [d[4], d[3]], [d[2]], set())
    assert not rollup._held(spec, [d[8]], [d[4], d[3]], [d[2]], {d[2], d[3], d[4]})
    assert rollup._held(spec, [], [d[4], d[3]], [], {d[3], d[4]})  # every day tried failed
    assert not rollup._held(spec, [], [d[4]], [], set())  # one failure is no systemic sign
    assert not rollup._held(spec, [d[8]], [d[4]], [], set())


async def test_a_resource_limit_skips_the_day_and_a_statement_timeout_is_not_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _errors, marked = _fake_full_day_build(
        monkeypatch,
        {
            date(2026, 12, 5): _db_error(psycopg.OperationalError, "53400"),
            date(2026, 12, 7): _db_error(psycopg.OperationalError, "57014"),
        },
    )
    calls: list[date] = []
    inner = rollup._build_day

    async def counting(conn: Any, spec: Any, day: date) -> int:
        calls.append(day)
        return await inner(conn, spec, day)

    monkeypatch.setattr(rollup, "_build_day", counting)
    days = [date(2026, 12, 5), date(2026, 12, 6), date(2026, 12, 7)]
    spec = rollup.TABLES["ticket_daily"]
    _rows, built, failed, _untried = await rollup._build_full_days(
        None, _settings(), spec, days, [], {}
    )  # type: ignore[arg-type]
    assert (built, failed) == ([days[1]], [days[0], days[2]]) and calls == days  # one attempt each
    assert marked == failed


async def test_a_lock_timeout_is_retried_once_and_a_failing_mark_aborts_the_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _db_error(psycopg.OperationalError, "55P03")
    _errors, _marked = _fake_full_day_build(monkeypatch, {date(2026, 12, 5): lock})
    calls: list[date] = []
    inner = rollup._build_day

    async def counting(conn: Any, spec: Any, day: date) -> int:
        calls.append(day)
        return await inner(conn, spec, day)

    async def broken_mark(engine: Any, spec: Any, day: date, seen: Any) -> None:
        raise ValueError("cannot mark")

    monkeypatch.setattr(rollup, "_build_day", counting)
    monkeypatch.setattr(rollup, "_mark_failed", broken_mark)
    spec = rollup.TABLES["ticket_daily"]
    with pytest.raises(ValueError, match="cannot mark"):
        await rollup._build_full_days(None, _settings(), spec, [date(2026, 12, 5)], [], {})  # type: ignore[arg-type]
    assert calls == [date(2026, 12, 5)] * 2  # retried once, then marked (and the mark failed)
