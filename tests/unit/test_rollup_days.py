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
