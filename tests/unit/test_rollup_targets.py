"""Identity-scoped rebuild planning of the daily rollup (pure, no database)."""

from __future__ import annotations

from datetime import date, timedelta

from cem.summary.rollup import QueueRow, TargetPlan, plan_targets

START = date(2026, 12, 1)
TODAY = date(2026, 12, 10)  # yesterday is the 9th
ALL = {START + timedelta(days=i) for i in range(9)}  # the 1st .. the 9th, all complete


def d(n: int) -> date:
    return date(2026, 12, n)


def row(rid: int, ident: int | None, day: int | None) -> QueueRow:
    scope = "ticket_noid_day" if ident is None else "ticket_day"
    return QueueRow(rid, scope, ident, None if day is None else d(day))


def plan(rows: list[QueueRow], **kw: object) -> TargetPlan:
    args: dict[str, object] = {
        "start": START,
        "today": TODAY,
        "complete": ALL,
        "full_days": set(),
        "budget": 1000,
        "day_scope": "ticket_day",
        "noid_scope": "ticket_noid_day",
    }
    args.update(kw)
    return plan_targets(rows, **args)  # type: ignore[arg-type]


def test_one_identity_rebuilds_from_its_day_through_yesterday() -> None:
    p = plan([row(1, 7, 6)])
    assert [(w.identity_id, w.days, w.row_ids, w.continue_from) for w in p.work] == [
        (7, [d(6), d(7), d(8), d(9)], (1,), None)
    ]
    assert p.left == 0


def test_rows_of_one_identity_share_a_target_and_the_earliest_day_wins() -> None:
    p = plan([row(1, 7, 8), row(2, 7, 5), row(3, 7, 9)])
    assert len(p.work) == 1
    assert p.work[0].days == [d(5), d(6), d(7), d(8), d(9)]
    assert p.work[0].row_ids == (1, 2, 3)


def test_targets_run_oldest_waiting_first() -> None:
    p = plan([row(5, 1, 9), row(2, 2, 9), row(9, 3, 9)])
    assert [w.identity_id for w in p.work] == [2, 1, 3]


def test_a_target_is_ordered_by_its_oldest_row() -> None:
    # identity 1 has a new row (id 10) but an old one (id 1): it still goes before identity 2 (id 4)
    p = plan([row(10, 1, 3), row(1, 1, 9), row(4, 2, 9)])
    assert [w.identity_id for w in p.work] == [1, 2]


def test_null_from_day_means_the_start() -> None:
    p = plan([row(1, 7, None)])
    assert p.work[0].days == [d(n) for n in range(1, 10)]


def test_from_day_before_the_start_is_clamped() -> None:
    p = plan([row(1, 7, 1)], start=d(5), complete={d(n) for n in range(5, 10)})
    assert p.work[0].days == [d(n) for n in range(5, 10)]


def test_the_no_identity_target_has_its_own_scope() -> None:
    p = plan([row(1, None, 8), row(2, 3, 9)])
    assert [(w.identity_id, w.scope) for w in p.work] == [
        (None, "ticket_noid_day"),
        (3, "ticket_day"),
    ]
    assert p.work[0].days == [d(8), d(9)]


def test_gap_days_and_days_of_the_full_plan_are_left_out() -> None:
    p = plan([row(1, 7, 4)], complete=ALL - {d(5)}, full_days={d(8), d(9)})
    assert p.work[0].days == [
        d(4),
        d(6),
        d(7),
    ]  # the 5th is a gap, the 8th and 9th are built in full


def test_all_days_covered_still_finishes_the_target() -> None:
    p = plan([row(1, 7, 8)], full_days={d(8), d(9)})
    assert p.work[0].days == [] and p.work[0].row_ids == (1,)
    assert p.left == 0


def test_a_from_day_of_today_or_later_has_no_days_but_is_finished() -> None:
    p = plan([row(1, 7, 10)])
    assert p.work[0].days == [] and p.work[0].continue_from is None


def test_no_start_finishes_every_target_without_days() -> None:
    p = plan([row(1, 7, 3), row(2, None, 3)], start=None, complete=set())
    assert [w.days for w in p.work] == [[], []]
    assert p.left == 0


def test_budget_split_builds_the_oldest_days_and_continues_from_the_first_left_out() -> None:
    p = plan([row(1, 7, 2)], budget=3)  # wants the 2nd .. the 9th
    (w,) = p.work
    assert w.days == [d(2), d(3), d(4)]
    assert w.continue_from == d(5)
    assert w.row_ids == (1,)
    assert p.left == 1


def test_targets_after_an_exhausted_budget_are_left_untouched() -> None:
    p = plan([row(1, 1, 8), row(2, 2, 8), row(3, 3, 8)], budget=4)
    # targets 1 and 2 use 2 days each; target 3 is not reached
    assert [(w.identity_id, w.days, w.continue_from) for w in p.work] == [
        (1, [d(8), d(9)], None),
        (2, [d(8), d(9)], None),
    ]
    assert p.left == 1 and p.head == 3 and p.finished == 2


def test_a_target_that_does_not_fit_the_rest_of_the_budget_is_not_started() -> None:
    p = plan([row(1, 1, 8), row(2, 2, 6), row(3, 3, 8)], budget=3)
    # target 1 uses 2 days; target 2 wants 4 and does not fit the 1 left: first next pass, not split now.
    # Target 3 (2 days) would fit but waits behind it: the line stays first come first served.
    assert [(w.identity_id, w.days) for w in p.work] == [(1, [d(8), d(9)])]
    assert p.left == 2 and p.head == 2 and p.continuation is None and p.finished == 1


def test_a_target_that_alone_exceeds_the_budget_is_split_even_when_it_is_not_first_in_line() -> (
    None
):
    p = plan([row(1, 1, 10), row(2, 2, 2)], budget=3)  # target 1 has no day to build
    assert [(w.identity_id, w.days, w.continue_from) for w in p.work] == [
        (1, [], None),
        (2, [d(2), d(3), d(4)], d(5)),
    ]
    assert p.continuation == (2, d(5)) and p.head is None and p.left == 1 and p.finished == 1


def test_no_day_targets_behind_a_deferred_target_are_still_finished() -> None:
    p = plan([row(1, 1, 8), row(2, 2, 2), row(3, 3, 10)], budget=3)
    assert [(w.identity_id, w.days) for w in p.work] == [(1, [d(8), d(9)]), (3, [])]
    assert p.left == 1 and p.head == 2


def test_a_churning_target_larger_than_the_budget_converges() -> None:
    """One identity spanning more days than the budget, a fresh old row queued every pass. With another
    target's work in the way it is deferred (first next pass) instead of restarting its first days, and
    alone it is split: its continuation moves to the front of the line and the days complete."""
    queue = [row(1, 9, 9), row(2, 1, 1)]  # a small target ahead of a 9-day target at budget 5
    next_id = 3
    built: list[tuple[int | None, date]] = []
    for _ in range(6):
        p = plan(queue, budget=5)
        claimed: set[int] = set()
        for w in p.work:
            built += [(w.identity_id, day) for day in w.days]
            claimed.update(w.row_ids)
            if w.continue_from is not None:
                queue.append(row(next_id, w.identity_id, w.continue_from.day))
                next_id += 1
        queue = [r for r in queue if r.rebuild_id not in claimed]
        queue.append(row(next_id, 1, 9))  # the churn: a fresh row, but a recent one
        next_id += 1
    assert {day for ident, day in built if ident == 1} == {d(n) for n in range(1, 10)}


def test_days_are_listed_only_as_far_as_the_budget_needs() -> None:
    """A target far longer than the budget costs the budget and one more day, not its whole span."""
    big = [row(1, 1, None), row(2, 2, None)]  # no from_day: the start, years back
    long_span = {date(2000, 1, 1) + timedelta(days=i) for i in range(10_000)}
    p = plan_targets(
        big,
        start=date(2000, 1, 1),
        today=date(2027, 6, 1),
        complete=long_span,
        full_days=set(),
        budget=5,
        day_scope="ticket_day",
        noid_scope="ticket_noid_day",
    )
    assert [(w.identity_id, len(w.days), w.continue_from) for w in p.work] == [
        (1, 5, date(2000, 1, 6))
    ]
    assert p.left == 2 and p.head == 2


def test_a_target_with_no_days_after_the_budget_is_still_finished() -> None:
    p = plan([row(1, 1, 2), row(2, 2, 10)], budget=2)
    assert [w.identity_id for w in p.work] == [1, 2]
    assert p.work[1].days == []


def test_a_churning_identity_does_not_delay_an_older_target() -> None:
    """Pass 1: identity 1 (old row) is cut by the budget and continues; identity 2 waits. Pass 2: a fresh
    -9 day row for identity 1 arrives behind the continuation, identity 2 (older row id) goes first."""
    first = plan([row(1, 1, 1), row(2, 2, 8)], budget=4)
    assert first.work[0].days == [d(1), d(2), d(3), d(4)] and first.work[0].continue_from == d(5)
    assert first.left == 2  # target 1 continues, target 2 is not reached
    # the next pass sees target 2's untouched row (2), the continuation (3) and a new old row for 1 (4)
    second = plan([row(2, 2, 8), row(3, 1, 5), row(4, 1, 1)], budget=4)
    assert second.work[0].identity_id == 2  # the oldest waiting row goes first
    assert second.work[0].continue_from is None and second.work[0].days == [d(8), d(9)]


def test_progress_converges_under_a_steady_stream_of_old_rows() -> None:
    """Every pass identity 1 gets a new row from the 1st; identity 2 still completes."""
    queue = [row(1, 2, 3), row(2, 1, 1)]
    next_id = 3
    done: set[int | None] = set()
    for _ in range(10):
        p = plan(queue, budget=6)
        claimed = set()
        for w in p.work:
            claimed.update(w.row_ids)
            if w.continue_from is None:
                done.add(w.identity_id)
            else:
                queue.append(row(next_id, w.identity_id, w.continue_from.day))
                next_id += 1
        queue = [r for r in queue if r.rebuild_id not in claimed]
        queue.append(row(next_id, 1, 1))  # the churn
        next_id += 1
    assert 2 in done


# ---- crossover: days many targets want are built in full -----------------------------------------------


def crossover_rows(n: int, day: int) -> list[QueueRow]:
    return [row(i + 1, 100 + i, day) for i in range(n)]


def test_days_wanted_by_enough_targets_are_promoted_and_dropped_from_every_target() -> None:
    p = plan(crossover_rows(5, 7), crossover=5, room=10)
    assert p.promoted == [d(7), d(8), d(9)]
    assert all(w.days == [] for w in p.work) and p.finished == 5 and p.left == 0


def test_fewer_targets_than_the_threshold_promote_nothing() -> None:
    p = plan(crossover_rows(4, 7), crossover=5, room=10)
    assert p.promoted == []
    assert [w.days for w in p.work] == [[d(7), d(8), d(9)]] * 4


def test_demand_counts_each_day_separately() -> None:
    # 3 targets from the 3rd, 2 more from the 7th: with a threshold of 4 only the days from the 7th qualify
    rows = [row(1, 1, 3), row(2, 2, 3), row(3, 3, 3), row(4, 4, 7), row(5, 5, 7)]
    p = plan(rows, crossover=4, room=10)
    assert p.promoted == [d(7), d(8), d(9)]
    assert p.work[0].days == [d(3), d(4), d(5), d(6)]  # the days before the 7th stay per target
    assert p.work[3].days == []


def test_promotion_is_limited_to_the_room_left_and_takes_the_most_wanted_days_first() -> None:
    rows = [row(1, 1, 3), row(2, 2, 3), row(3, 3, 3), row(4, 4, 7), row(5, 5, 7)]
    p = plan(rows, crossover=2, room=2)
    # the 7th, 8th and 9th are wanted by 5 targets, the 3rd to 6th by 3: two of the three most wanted days
    assert len(p.promoted) == 2 and set(p.promoted) <= {d(7), d(8), d(9)}
    assert not set(p.promoted) & {day for w in p.work for day in w.days}


def test_no_room_means_no_promotion() -> None:
    assert plan(crossover_rows(5, 7), crossover=5, room=0).promoted == []
    assert plan(crossover_rows(5, 7)).promoted == []  # no threshold given


def test_only_complete_days_outside_the_full_plan_are_promoted() -> None:
    p = plan(
        crossover_rows(3, 4), crossover=3, room=10, complete=ALL - {d(6)}, full_days={d(8), d(9)}
    )
    assert p.promoted == [
        d(4),
        d(5),
        d(7),
    ]  # the 6th is a gap, the 8th and 9th are built in full already


def test_other_scopes_are_ignored() -> None:
    p = plan([QueueRow(1, "ticket_all_day", None, d(1)), QueueRow(2, "identity", 7, None)])
    assert p.work == [] and p.left == 0
