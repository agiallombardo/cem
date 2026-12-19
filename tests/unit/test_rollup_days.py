"""Day selection of the daily rollup (pure, no database)."""

from __future__ import annotations

from datetime import date, timedelta

from cem.summary.rollup import select_days

START = date(2026, 12, 1)
TODAY = date(2026, 12, 10)  # yesterday is the 9th
ALL = {START + timedelta(days=i) for i in range(9)}  # the 1st .. the 9th


def d(n: int) -> date:
    return date(2026, 12, n)


def pick(**kw):  # type: ignore[no-untyped-def]
    args = {
        "start": START,
        "today": TODAY,
        "complete": ALL,
        "queue_from": [],
        "lookback": 0,
        "cap": 100,
    }
    args.update(kw)
    return select_days(**args)


def test_nothing_to_do_when_everything_is_complete() -> None:
    assert pick().days == []


def test_never_built_days_are_all_days_oldest_first() -> None:
    plan = pick(complete=set())
    assert plan.days == [d(n) for n in range(1, 10)]
    assert plan.first_cut is None


def test_gaps_only() -> None:
    assert pick(complete=ALL - {d(3), d(7)}).days == [d(3), d(7)]


def test_today_is_never_built() -> None:
    assert d(10) not in pick(complete=set(), lookback=5).days


def test_queue_from_day_rebuilds_through_yesterday() -> None:
    assert pick(queue_from=[d(6)]).days == [d(6), d(7), d(8), d(9)]


def test_queue_takes_the_earliest_from_day_and_null_means_the_start() -> None:
    assert pick(queue_from=[d(8), d(5)]).days == [d(5), d(6), d(7), d(8), d(9)]
    assert pick(queue_from=[d(8), None]).days == [d(n) for n in range(1, 10)]


def test_queue_from_day_before_start_is_clamped() -> None:
    assert pick(start=d(5), complete={d(5), d(6), d(7), d(8), d(9)}, queue_from=[d(1)]).days == [
        d(n) for n in range(5, 10)
    ]


def test_queue_from_day_today_or_later_builds_nothing() -> None:
    assert pick(queue_from=[d(10)]).days == []


def test_lookback_rebuilds_the_last_days_even_when_complete() -> None:
    assert pick(lookback=3).days == [d(7), d(8), d(9)]


def test_lookback_does_not_reach_before_the_start() -> None:
    plan = pick(start=d(8), complete={d(8), d(9)}, lookback=10)
    assert plan.days == [d(8), d(9)]


def test_union_has_no_duplicates() -> None:
    plan = pick(complete=ALL - {d(8)}, queue_from=[d(7)], lookback=3)
    assert plan.days == [d(7), d(8), d(9)]


def test_cap_keeps_yesterday_then_the_oldest_gaps_and_reports_the_first_day_left_out() -> None:
    plan = pick(complete=set(), cap=4)
    assert plan.days == [d(1), d(2), d(3), d(9)]
    assert plan.first_cut == d(4)


def test_yesterday_is_built_when_old_queue_days_exceed_the_cap() -> None:
    plan = pick(queue_from=[d(1)], cap=3)
    assert d(9) in plan.days
    assert plan.days == [d(1), d(2), d(9)]
    assert plan.first_cut == d(3)


def test_lookback_and_gaps_come_before_queue_days() -> None:
    # the 8th is a never-built gap; the queue wants the 1st .. 9th; lookback 1 = the 9th
    plan = pick(complete=ALL - {d(8)}, queue_from=[d(1)], lookback=1, cap=3)
    assert plan.days == [d(1), d(8), d(9)]
    assert plan.first_cut == d(2)


def test_first_cut_covers_every_cut_day() -> None:
    plan = pick(complete=set(), queue_from=[d(1)], lookback=2, cap=4)
    cut = set(pick(complete=set(), queue_from=[d(1)], lookback=2, cap=100).days) - set(plan.days)
    assert plan.first_cut == min(cut)


def test_gaps_left_counts_the_never_completed_days_the_cap_cut() -> None:
    # gaps 1..4 and 8; the queue wants 1..9 (the rest is queue-only); cap 3
    plan = pick(complete={d(5), d(6), d(7), d(9)}, queue_from=[d(1)], cap=3)
    assert plan.days == [d(1), d(2), d(9)]  # yesterday first, then the oldest gaps
    assert plan.gaps_left == 3  # the 3rd, 4th and 8th
    assert pick(complete=set(), cap=9).gaps_left == 0
    assert pick(complete=set(), cap=4).gaps_left == 5  # 1..9 minus the 4 kept


def test_cap_exactly_met_has_no_continuation() -> None:
    plan = pick(complete=set(), cap=9)
    assert len(plan.days) == 9
    assert plan.first_cut is None


def test_no_start_or_start_after_yesterday_builds_nothing() -> None:
    assert pick(start=None, complete=set()).days == []
    assert pick(start=d(10), complete=set()).days == []


def test_yesterday_is_built_when_the_cap_is_below_the_lookback() -> None:
    plan = pick(lookback=5, cap=2)
    assert plan.days == [d(8), d(9)]  # newest first, so the cap cuts the oldest recent days
    assert plan.first_cut == d(5)  # the oldest cut recent day


def test_recent_days_are_taken_newest_first() -> None:
    plan = pick(lookback=4, cap=3)
    assert plan.days == [d(7), d(8), d(9)]


# ---- waiting days: the last tier, rotated ----------------------------------------------------------------


def test_waiting_days_leave_every_tier_and_come_back_as_retry() -> None:
    # the 3rd and 8th wait (not complete); the 9th is queued and in the lookback; the 5th is a plain gap
    done = ALL - {d(3), d(5), d(8)}
    plan = pick(complete=done, retry={d(3), d(8)}, queue_from=[d(9)], lookback=1)
    assert plan.days == [d(5), d(9)]  # fresh: the gap and the lookback day, never a waiting day
    assert plan.retry == [d(3), d(8)] and plan.waiting_left == 0


def test_a_waiting_yesterday_is_not_fresh_even_inside_the_lookback_or_the_queue() -> None:
    plan = pick(complete=ALL - {d(9)}, retry={d(9)}, lookback=2, queue_from=[d(1)])
    assert d(9) not in plan.days and plan.retry == [d(9)]
    assert plan.days == [d(n) for n in range(1, 9)]  # the queue range minus the waiting day
    assert pick(complete=ALL - {d(9)}, retry={d(9)}).days == []


def test_waiting_days_take_only_the_room_the_fresh_days_leave() -> None:
    waiting = {d(2), d(3), d(4), d(5)}
    done = ALL - waiting
    plan = pick(complete=done, retry=waiting, lookback=2, cap=4)
    assert plan.days == [d(8), d(9)]  # the lookback
    assert plan.retry == [d(2), d(3)] and plan.waiting_left == 2  # the room is 4 - 2
    full = pick(complete=ALL - {d(2)} - {d(1)}, retry={d(1), d(2)}, lookback=3, cap=3)
    assert full.days == [d(7), d(8), d(9)] and full.retry == [] and full.waiting_left == 2


def test_a_waiting_day_is_never_cut_into_the_continuation() -> None:
    waiting = {d(1), d(2)}
    plan = pick(complete=set(), retry=waiting, cap=3)  # gaps 3..9 and two waiting days
    assert plan.days == [d(3), d(4), d(9)]  # yesterday, then the oldest fresh gaps
    assert plan.first_cut == d(5)  # the oldest fresh day left out, not the waiting 1st
    assert plan.retry == [] and plan.waiting_left == 2
    assert plan.gaps_left == 4  # the 5th .. 8th


def test_the_waiting_days_rotate_by_the_turn() -> None:
    waiting = {d(2), d(4), d(6), d(8)}
    done = ALL - waiting
    first = pick(complete=done, retry=waiting, cap=2, turn=0)
    assert first.retry == [d(2), d(4)] and first.waiting_left == 2
    assert pick(complete=done, retry=waiting, cap=2, turn=1).retry == [d(4), d(6)]
    assert pick(complete=done, retry=waiting, cap=2, turn=3).retry == [d(8), d(2)]
    assert pick(complete=done, retry=waiting, cap=2, turn=4).retry == [d(2), d(4)]  # a full circle
    # every waiting day is taken within len(waiting) passes
    taken = {x for t in range(4) for x in pick(complete=done, retry=waiting, cap=2, turn=t).retry}
    assert taken == waiting


def test_waiting_days_outside_start_and_yesterday_are_ignored() -> None:
    plan = pick(start=d(5), complete={d(5)}, retry={d(2), d(10), d(12)}, cap=50)
    assert plan.retry == [] and plan.waiting_left == 0
    assert plan.days == [d(6), d(7), d(8), d(9)]


def test_no_retry_leaves_the_plan_as_before() -> None:
    plan = pick(complete=set(), cap=4)
    assert plan.retry == [] and plan.waiting_left == 0
    assert plan.days == [d(1), d(2), d(3), d(9)] and plan.first_cut == d(4)
