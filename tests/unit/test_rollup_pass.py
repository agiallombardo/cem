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
    waiting_left = kw.pop("waiting_left", 0)
    return TableResult(
        name,
        1,
        1,
        0,
        1,
        cut is not None or waiting_left > 0,
        first_cut,
        gaps_left,
        kw.pop("built", 0),
        targets_left,
        waiting_left=waiting_left,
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


async def test_stopped_passes_are_standing_still_even_when_first_cut_advances(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """L14-1: a stopped pass marks untried days waiting, so first_cut moves later with nothing built."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [_pass(ticket_daily={"cut": c, "stopped": True}) for c in (3, 5, 7, 9)]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits[1:] == [3600, 3600, 3600]  # no pass after the first counts as moved
    assert events == [
        ("rollup_not_converging", {"table": "ticket_daily", "passes": 3}),
        ("rollup_not_converging", {"table": "ticket_daily", "passes": 4}),
    ]


async def test_day_stopped_passes_are_standing_still_when_only_first_cut_advances(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """L14-1: after a day stop untried days wait, so first_cut moves later with nothing built outside the
    lookback tier (``backlog_built`` 0): not moved, whatever first_cut does."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [
        _pass(ticket_daily={"cut": c, "gaps_left": 50, "days_stopped": True, "days_failed": 2})
        for c in (3, 5, 7, 9)
    ]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600]  # the first pass was news
    assert events == [("rollup_not_converging", {"table": "ticket_daily", "passes": 3})]


async def test_e15_day_stopped_passes_that_build_backlog_days_are_progress_with_waiting_days_constant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """E15-1: capped with no gaps, the waiting days constant, a day stop every pass, but eight backlog days
    built each pass and first_cut advancing: moved every pass, 60 s pauses, no warning."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [
        _pass(
            ticket_daily={
                "cut": c,
                "gaps_left": 0,
                "waiting_left": 5,
                "days_stopped": True,
                "backlog_built": 8,
                "days_failed": 2,
            }
        )
        for c in (3, 5, 7, 9)
    ] + [_pass()]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4 + [3600]
    assert events == []


async def test_b15_1_a_day_stopped_pass_with_a_built_backlog_day_is_progress_with_left_equal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B15-1: no untried days, the days left out equal (48 gaps + 2 failed = 50), first_cut later and a
    backlog day built: moved."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [_pass(ticket_daily=(3, 50))] + [
        _pass(
            ticket_daily={
                "cut": c,
                "gaps_left": 48,
                "days_stopped": True,
                "backlog_built": 1,
                "days_failed": 2,
            }
        )
        for c in (5, 7, 9)
    ]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4
    assert events == []


async def test_b15_2_day_stopped_passes_with_fewer_left_but_no_backlog_built_are_standing_still(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B15-2: a clean pass leaves 50 out, then three day-stopped passes (a systemic failure: 2 failed, 8
    untried and waiting, 40 gaps; first_cut later; nothing built outside the lookback tier). Pass 1 is news
    (first sight); passes 2, 3 and 4 are not moved, so stalled counts 1, 2, 3 and the warning fires once, on
    pass 4 (``NOT_CONVERGING_PASSES`` = 3)."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [_pass(ticket_daily=(3, 50))] + [
        _pass(
            ticket_daily={
                "cut": 5,
                "gaps_left": 40,
                "waiting_left": 8,
                "days_failed": 2,
                "days_stopped": True,
                "backlog_built": 0,
            }
        )
    ] * 3
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600]
    assert events == [("rollup_not_converging", {"table": "ticket_daily", "passes": 3})]


async def test_day_stopped_passes_with_target_progress_are_still_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [
        _pass(
            ticket_daily={
                "cut": 3,
                "gaps_left": 50,
                "days_stopped": True,
                "backlog_built": 0,
                "days_failed": 2,
                "targets_left": t,
            }
        )
        for t in (9, 7, 5)
    ]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 3
    assert events == []


async def test_p16_1_day_stopped_passes_that_leave_the_same_days_out_stand_still_despite_backlog_built(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P16-1: every pass builds one day outside the lookback tier, then two waiting days fail and stop the
    day builds; nothing is cut, one waiting day is left out, the same two fail again. The days left out
    (1 waiting + 2 failed) and first_cut (None) never change: not moved after the first pass."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    step = {"waiting_left": 1, "days_failed": 2, "days_stopped": True, "backlog_built": 1}
    waits = await _loop_waits(monkeypatch, [_pass(ticket_daily=step)] * 4)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600]
    assert events == [("rollup_not_converging", {"table": "ticket_daily", "passes": 3})]


async def test_e16_1_a_waiting_only_backlog_that_drains_under_day_stops_is_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """E16-1: nothing cut (first_cut None), only waiting days left out; each pass builds eight waiting days
    before two failing ones stop it. Fewer days left out each pass (40, 32, 24, 16 waiting + 2 failed): moved
    every pass, 60 s pauses, no warning."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    plan = [
        _pass(
            ticket_daily={
                "waiting_left": w,
                "days_failed": 2,
                "days_stopped": True,
                "backlog_built": 8,
            }
        )
        for w in (40, 32, 24, 16)
    ]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S] * 4
    assert events == []


async def test_e16_2_a_clean_pass_after_a_day_stop_counts_the_failed_days_it_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """E16-2: a clean pass leaves 50 out; a day-stopped pass leaves 48 gaps + 2 failed = 50 (not moved: no
    day built outside the lookback tier); the next clean pass leaves 49 with first_cut unchanged: one day
    fewer, moved."""
    plan = [
        _pass(ticket_daily=(3, 50)),
        _pass(
            ticket_daily={
                "cut": 3,
                "gaps_left": 48,
                "days_failed": 2,
                "days_stopped": True,
                "backlog_built": 0,
            }
        ),
        _pass(ticket_daily=(3, 49)),
    ]
    waits = await _loop_waits(monkeypatch, plan)
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, rollup.CAPPED_PAUSE_S]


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
) -> tuple[list[str], list[list[date]]]:
    """Patch the day build to raise ``fail[day]``; returns the logged error events and the day lists
    ``_mark_waiting`` was called with."""
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def fake_tx(engine: Any, actor: str, **kw: Any) -> Any:
        yield "conn"

    async def fake_build(conn: Any, spec: Any, day: date) -> int:
        if day in fail:
            raise fail[day]
        return 2

    errors: list[str] = []
    marked: list[list[date]] = []

    async def fake_mark(engine: Any, spec: Any, days: Any) -> None:
        marked.append(list(days))

    monkeypatch.setattr(rollup, "transaction", fake_tx)
    monkeypatch.setattr(rollup, "_build_day", fake_build)
    monkeypatch.setattr(rollup, "_mark_waiting", fake_mark)
    monkeypatch.setattr(rollup.log, "error", lambda event, **kw: errors.append(event))
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: None)
    return errors, marked


async def test_a_failing_full_day_is_skipped_and_the_other_days_still_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One old day that always fails must not stop yesterday (built after it): it is logged, kept as a failure,
    marked waiting once at the end and left out of the built days; a lost connection still aborts."""
    errors, marked = _fake_full_day_build(monkeypatch, {date(2026, 12, 5): ValueError("boom")})
    failures: list[Exception] = []
    days = [date(2026, 12, 5), date(2026, 12, 8), date(2026, 12, 9)]
    spec = rollup.TABLES["ticket_daily"]
    ps = rollup._PassState()
    rows, built, not_built = await rollup._build_full_days(
        None,  # type: ignore[arg-type]
        _settings(),
        spec,
        days,
        failures,
        ps,
    )
    assert (rows, built, not_built) == (4, days[1:], days[:1])
    assert errors == ["rollup_day_failed"] and len(failures) == 1
    assert marked == [days[:1]]
    assert ps.built and ps.failures == 1 and ps.day_streak == 0  # a built day ended the streak

    async def gone(conn: Any, spec: Any, day: date) -> int:
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(rollup, "_build_day", gone)
    with pytest.raises(psycopg.OperationalError):
        await rollup._build_full_days(None, _settings(), spec, days, [], rollup._PassState())  # type: ignore[arg-type]


async def test_two_failed_days_in_a_row_stop_the_day_builds_and_every_day_not_built_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The second failure in a row ends the day builds without raising; the failed and the untried days are
    marked waiting by one call; a day built in between resets the streak."""
    boom = ValueError("boom")
    days = [date(2026, 12, d) for d in range(5, 10)]
    spec = rollup.TABLES["ticket_daily"]
    _errors, marked = _fake_full_day_build(
        monkeypatch, {days[0]: boom, days[1]: boom, days[2]: boom}
    )
    ps = rollup._PassState()
    _rows, built, not_built = await rollup._build_full_days(None, _settings(), spec, days, [], ps)  # type: ignore[arg-type]
    assert (built, not_built) == ([], days) and marked == [days]
    assert ps.stopped and ps.days_stopped  # nothing built, two failed

    _errors, marked = _fake_full_day_build(
        monkeypatch, {days[0]: boom, days[2]: boom, days[4]: boom}
    )
    ps = rollup._PassState()
    _rows, built, not_built = await rollup._build_full_days(None, _settings(), spec, days, [], ps)  # type: ignore[arg-type]
    assert not_built == [days[0], days[2], days[4]] and built == [days[1], days[3]]
    assert marked == [not_built]
    assert not ps.stopped and not ps.days_stopped  # the last failure is a streak of one


async def test_a_pass_that_built_something_is_not_stopped_but_its_day_builds_can_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    boom = ValueError("boom")
    days = [date(2026, 12, d) for d in range(5, 10)]
    spec = rollup.TABLES["ticket_daily"]
    _errors, marked = _fake_full_day_build(monkeypatch, {days[1]: boom, days[2]: boom})
    ps = rollup._PassState()
    _rows, built, not_built = await rollup._build_full_days(None, _settings(), spec, days, [], ps)  # type: ignore[arg-type]
    assert built == [days[0]] and not_built == days[1:] and marked == [days[1:]]
    assert ps.built and not ps.stopped and ps.days_stopped
    # a later phase with the same state tries nothing, and marks what it was given
    _rows, built, not_built = await rollup._build_full_days(
        None, _settings(), spec, days[:2], [], ps
    )  # type: ignore[arg-type]
    assert built == [] and not_built == days[:2] and marked[-1] == days[:2]


def test_the_pass_state_counts_targets_for_the_stop_but_not_for_the_day_streak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    spec = rollup.TABLES["ticket_daily"]
    ps = rollup._PassState()
    ps.failed(spec, day=True)
    ps.failed(spec, day=False)  # a target: counts for the stop, adds nothing to the streak
    assert ps.stopped and ps.day_streak == 1 and ps.days_stopped
    ps.failed(spec, day=False)
    assert events == [("rollup_pass_stopped", {"table": "ticket_daily", "failures": 2})]  # once
    built = rollup._PassState(built=True, failures=5, day_streak=1)
    assert not built.stopped and not built.days_stopped
    built.failed(spec, day=True)
    assert not built.stopped and built.days_stopped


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
    _rows, built, not_built = await rollup._build_full_days(
        None,  # type: ignore[arg-type]
        _settings(),
        spec,
        days,
        [],
        rollup._PassState(),
    )
    assert (built, not_built) == (
        [days[1]],
        [days[0], days[2]],
    ) and calls == days  # one attempt each
    assert marked == [not_built]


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

    async def broken_mark(engine: Any, spec: Any, days: Any) -> None:
        raise ValueError("cannot mark")

    monkeypatch.setattr(rollup, "_build_day", counting)
    monkeypatch.setattr(rollup, "_mark_waiting", broken_mark)
    spec = rollup.TABLES["ticket_daily"]
    with pytest.raises(ValueError, match="cannot mark"):
        await rollup._build_full_days(
            None,  # type: ignore[arg-type]
            _settings(),
            spec,
            [date(2026, 12, 5)],
            [],
            rollup._PassState(),
        )
    assert calls == [date(2026, 12, 5)] * 2  # retried once, then marked (and the mark failed)


async def test_waiting_days_left_out_are_progress_while_the_count_falls_or_the_cut_goes_away(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A table with only waiting days left out (no first_cut) is capped: fewer left is progress, the same
    number pass after pass is a stall with the warning; a first_cut that goes away is progress too."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(rollup.log, "warning", lambda event, **kw: events.append((event, kw)))
    only_waiting = {"waiting_left": 5}
    waits = await _loop_waits(
        monkeypatch,
        [_pass(ticket_daily=dict(only_waiting))] * 5,
    )
    assert waits == [rollup.CAPPED_PAUSE_S, 3600, 3600, 3600, 3600]
    assert events == [
        ("rollup_not_converging", {"table": "ticket_daily", "passes": 3}),
        ("rollup_not_converging", {"table": "ticket_daily", "passes": 4}),
    ]
    events.clear()
    plan = [_pass(ticket_daily={"waiting_left": n}) for n in (9, 7, 4)]
    assert await _loop_waits(monkeypatch, [*plan, _pass()]) == [rollup.CAPPED_PAUSE_S] * 3 + [3600]
    assert events == []
    # the cut is gone (first_cut -> None) while waiting days remain at the same count: progress
    plan = [
        _pass(ticket_daily={"cut": 4, "waiting_left": 3}),
        _pass(ticket_daily={"waiting_left": 3}),
    ]
    assert await _loop_waits(monkeypatch, [*plan, _pass()]) == [
        rollup.CAPPED_PAUSE_S,
        rollup.CAPPED_PAUSE_S,
        3600,
    ]
    # first_cut later is progress, none to a date is not
    plan = [
        _pass(ticket_daily={"cut": 4}),
        _pass(ticket_daily={"cut": 6}),
        _pass(ticket_daily={"cut": 6}),
    ]
    assert await _loop_waits(monkeypatch, plan) == [
        rollup.CAPPED_PAUSE_S,
        rollup.CAPPED_PAUSE_S,
        3600,
    ]
    assert events == []
