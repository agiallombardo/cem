from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from cem.ingestion.scheduling import (
    ActiveJob,
    EnqueueRequest,
    FeedState,
    backoff_delay,
    consecutive_failed_jobs,
    decide_retry,
    due_feeds,
    held_off_s,
    is_due_ignoring_hold,
    maintenance_due,
    next_window,
    plan_enqueue,
    plan_windows,
    retry_hold_s,
)

NOW = datetime(2026, 11, 27, 12, tzinfo=UTC)
HOUR = timedelta(hours=1)


def feed(entity: str = "account", **kw) -> FeedState:
    base = dict(
        source_system_id=1, source_system="sf", entity=entity, is_enabled=True, retired_at=None,
        paused_until=None, expected_interval=HOUR, last_success_at=NOW - 2 * HOUR,
        has_active_job=False,
    )  # fmt: skip
    base.update(kw)
    return FeedState(**base)


# ---- scheduler: hold-off after a failed or cancelled job (finding G1) -----------------------------


def held(statuses: tuple[str, ...], age_s: float, **kw: Any) -> FeedState:
    return feed(recent_job_statuses=statuses, last_job_age_s=age_s, **kw)


def test_consecutive_failed_jobs_stops_at_the_first_non_failure() -> None:
    assert consecutive_failed_jobs(()) == 0
    assert consecutive_failed_jobs(("failed", "failed", "succeeded", "failed")) == 2
    assert consecutive_failed_jobs(("cancelled", "failed")) == 0


def test_a_failed_job_holds_the_feed_off_for_the_backoff_not_the_next_tick() -> None:
    f = held(("failed",), 29.0)
    assert due_feeds([f], NOW, 30.0, 3600.0) == []  # the next scheduler tick must not retry it
    assert due_feeds([held(("failed",), 30.0)], NOW, 30.0, 3600.0) != []


def test_the_hold_off_doubles_per_consecutive_failed_job_up_to_the_cap() -> None:
    day = timedelta(days=1)
    holds = [
        retry_hold_s(held(("failed",) * n, 0, expected_interval=day), 30.0, 3600.0)
        for n in (1, 2, 3, 4, 8, 9, 12)
    ]
    assert holds == [30, 60, 120, 240, 3600, 3600, 3600]


def test_the_hold_off_never_exceeds_the_expected_interval() -> None:
    f = held(("failed", "failed", "failed"), 0, expected_interval=timedelta(seconds=100))
    assert retry_hold_s(f, 30.0, 3600.0) == 100


def test_held_off_s_is_the_hold_still_to_run_and_separable_from_due() -> None:
    f = held(("failed",), 10.0)
    assert held_off_s(f, 60.0, 600.0) == 50.0
    assert held_off_s(held(("failed",), 90.0), 60.0, 600.0) == 0.0
    assert held_off_s(feed(), 60.0, 600.0) == 0.0  # no job yet
    assert is_due_ignoring_hold(f, NOW)  # would be due but for the hold
    assert not is_due_ignoring_hold(held(("failed",), 10.0, has_active_job=True), NOW)
    assert not is_due_ignoring_hold(held(("failed",), 10.0, last_success_at=NOW - HOUR / 2), NOW)


def test_a_cancelled_job_holds_for_the_base_delay_only() -> None:
    assert retry_hold_s(held(("cancelled", "failed", "failed"), 0), 30.0, 3600.0) == 30
    assert due_feeds([held(("cancelled",), 10.0)], NOW, 30.0, 3600.0) == []
    assert due_feeds([held(("cancelled",), 31.0)], NOW, 30.0, 3600.0) != []


def test_a_success_resets_the_hold_off() -> None:
    f = held(("succeeded", "failed", "failed"), 0.0)
    assert retry_hold_s(f, 30.0, 3600.0) == 0
    assert due_feeds([f], NOW, 30.0, 3600.0) != []


def test_a_feed_that_never_succeeded_is_held_after_a_failed_job_too() -> None:
    assert due_feeds([held(("failed",), 5.0, last_success_at=None)], NOW, 30.0, 3600.0) == []


def test_the_hold_off_does_not_make_a_feed_due_that_is_not() -> None:
    f = held(("failed",), 10_000.0, last_success_at=NOW - timedelta(minutes=5))
    assert due_feeds([f], NOW, 30.0, 3600.0) == []


# ---- scheduler: due feeds -----------------------------------------------------------------------


def test_due_when_interval_elapsed_or_never_loaded() -> None:
    feeds = [
        feed("old"),
        feed("never", last_success_at=None),
        feed("exact", last_success_at=NOW - HOUR),
    ]
    assert [f.entity for f in due_feeds(feeds, NOW)] == ["old", "never", "exact"]


def test_not_due_when_recent_success() -> None:
    assert due_feeds([feed(last_success_at=NOW - timedelta(minutes=59))], NOW) == []


@pytest.mark.parametrize(
    "override",
    [
        {"is_enabled": False},
        {"retired_at": NOW - HOUR},
        {"paused_until": NOW + HOUR},
        {"has_active_job": True},
    ],
)
def test_never_due_when_disabled_retired_paused_or_already_active(override: dict) -> None:
    assert due_feeds([feed(**override)], NOW) == []


def test_pause_that_has_expired_no_longer_blocks() -> None:
    assert len(due_feeds([feed(paused_until=NOW - timedelta(minutes=1))], NOW)) == 1


# ---- maintenance (once per UTC day) -------------------------------------------------------------


def test_maintenance_due_once_per_utc_day() -> None:
    assert maintenance_due(None, NOW)
    assert not maintenance_due(NOW - timedelta(hours=11), NOW)  # same UTC day
    assert maintenance_due(NOW - timedelta(hours=13), NOW)  # yesterday 23:00 UTC
    assert maintenance_due(
        datetime(2026, 11, 26, 23, 59, tzinfo=UTC), datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    )
    assert not maintenance_due(
        datetime(2026, 11, 27, 0, 0, tzinfo=UTC), datetime(2026, 11, 27, 23, 59, tzinfo=UTC)
    )


# ---- retry backoff ------------------------------------------------------------------------------


def test_backoff_doubles_with_jitter_between_half_and_full_ceiling() -> None:
    lo, hi = (lambda: 0.0), (lambda: 1.0)
    assert backoff_delay(1, 30, 3600, lo) == timedelta(seconds=15)
    assert backoff_delay(1, 30, 3600, hi) == timedelta(seconds=30)
    assert backoff_delay(2, 30, 3600, hi) == timedelta(seconds=60)
    assert backoff_delay(3, 30, 3600, hi) == timedelta(seconds=120)
    assert backoff_delay(4, 30, 3600, lo) == timedelta(seconds=120)  # ceiling 240, jitter floor


def test_backoff_is_capped() -> None:
    assert backoff_delay(20, 30, 600, lambda: 1.0) == timedelta(seconds=600)


def test_retry_until_max_attempts_then_fail() -> None:
    """``failed_attempts`` counts the run that just ended; max_attempts failed runs are allowed."""
    d1 = decide_retry(1, 3, NOW, 30, 3600, lambda: 1.0)
    assert d1.requeue and d1.not_before == NOW + timedelta(seconds=30)
    d2 = decide_retry(2, 3, NOW, 30, 3600, lambda: 1.0)
    assert d2.not_before == NOW + timedelta(seconds=60)
    d3 = decide_retry(3, 3, NOW, 30, 3600, lambda: 1.0)
    assert not d3.requeue and d3.not_before is None
    assert d1.delay_s == 30.0 and d3.delay_s is None


# ---- backfill windows ---------------------------------------------------------------------------


def test_plan_windows_chunks_and_clips() -> None:
    a = datetime(2026, 1, 1, tzinfo=UTC)
    out = plan_windows(a, a + timedelta(days=2, hours=6), timedelta(days=1))
    assert out == [
        (a, a + timedelta(days=1)),
        (a + timedelta(days=1), a + timedelta(days=2)),
        (a + timedelta(days=2), a + timedelta(days=2, hours=6)),
    ]


def test_next_window_resumes_from_cursor_and_ends() -> None:
    a = datetime(2026, 1, 1, tzinfo=UTC)
    end = a + timedelta(days=3)
    day = timedelta(days=1)
    assert next_window(a, end, None, day) == (a, a + day)
    assert next_window(a, end, a + 2 * day, day) == (a + 2 * day, end)
    assert next_window(a, end, end, day) is None


def test_next_window_rejects_a_non_positive_chunk() -> None:
    a = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError):
        next_window(a, a + timedelta(days=1), None, timedelta(0))


def test_the_18_month_backfill_is_about_548_daily_chunks() -> None:
    a = datetime(2025, 5, 1, tzinfo=UTC)
    b = datetime(2026, 11, 1, tzinfo=UTC)
    assert len(plan_windows(a, b, timedelta(days=1))) == (b - a).days == 549


# ---- coalescing ---------------------------------------------------------------------------------


W1 = datetime(2026, 1, 1, tzinfo=UTC)
W2 = datetime(2026, 2, 1, tzinfo=UTC)


def req(kind: str = "manual", **kw: Any) -> EnqueueRequest:
    return EnqueueRequest(kind, **kw)


def test_no_active_job_creates() -> None:
    assert plan_enqueue([], req()).action == "create"


def test_manual_start_merges_into_a_queued_scheduled_job() -> None:
    d = plan_enqueue([ActiveJob(7, "scheduled", "queued")], req())
    assert (d.action, d.job_id) == ("merge", 7)


@pytest.mark.parametrize("status", ["running", "paused"])
def test_a_running_or_paused_job_is_returned_not_duplicated(status: str) -> None:
    d = plan_enqueue([ActiveJob(7, "scheduled", status)], req())
    assert (d.action, d.job_id) == ("existing", 7)


def test_delta_watermark_rules() -> None:
    queued = ActiveJob(7, "scheduled", "queued")
    assert plan_enqueue([queued], req(start_watermark="w")).action == "merge"  # sets it
    same = ActiveJob(7, "manual", "queued", start_watermark="w")
    assert plan_enqueue([same], req(start_watermark="w")).action == "merge"
    assert plan_enqueue([same], req()).action == "merge"  # no watermark asked: equivalent
    other = plan_enqueue([same], req(start_watermark="x"))
    assert (other.action, other.job_id) == ("conflict", 7)
    # a running / paused job cannot be moved to a watermark it is not already on
    for status in ("running", "paused"):
        run = ActiveJob(7, "scheduled", status)
        assert plan_enqueue([run], req(start_watermark="w")).action == "conflict"
        on = ActiveJob(7, "manual", status, start_watermark="w")
        assert plan_enqueue([on], req(start_watermark="w")).action == "existing"
    # a queued job that already made progress keeps its start
    resumed = ActiveJob(7, "scheduled", "queued", has_checkpoint=True)
    assert plan_enqueue([resumed], req(start_watermark="w")).action == "conflict"
    assert plan_enqueue([resumed], req()).action == "merge"


def test_shadow_uses_the_watermark_rule() -> None:
    queued = ActiveJob(7, "shadow", "queued", start_watermark="a")
    assert plan_enqueue([queued], req("shadow", start_watermark="a")).action == "merge"
    assert plan_enqueue([queued], req("shadow", start_watermark="b")).action == "conflict"


def test_backfill_merges_only_the_same_window() -> None:
    run = ActiveJob(7, "backfill", "queued", window_from=W1, window_to=W2)
    assert plan_enqueue([run], req("backfill", window_from=W1, window_to=W2)).action == "merge"
    d = plan_enqueue([run], req("backfill", window_from=W1, window_to=W2 + timedelta(days=1)))
    assert (d.action, d.job_id) == ("conflict", 7)
    running = ActiveJob(7, "backfill", "running", window_from=W1, window_to=W2)
    assert (
        plan_enqueue([running], req("backfill", window_from=W1, window_to=W2)).action == "existing"
    )
    assert (
        plan_enqueue([running], req("backfill", window_from=W2, window_to=W2)).action == "conflict"
    )


def test_parity_merges_only_identical_params() -> None:
    p = {"left": {"shadow_job_id": 5}, "right": {"source_system": "sf", "entity": "a"},
         "compare_mode": "payload_hash", "key_map": None}  # fmt: skip
    queued = ActiveJob(7, "parity", "queued", params=p)
    assert plan_enqueue([queued], req("parity", params=dict(p))).action == "merge"
    assert plan_enqueue([queued], req("parity", params={**p, "key_map": "m"})).action == "conflict"
    assert (
        plan_enqueue(
            [queued], req("parity", params={**p, "compare_mode": "projection_hash"})
        ).action
        == "conflict"
    )
    running = ActiveJob(7, "parity", "running", params=p)
    assert plan_enqueue([running], req("parity", params=dict(p))).action == "existing"
    assert plan_enqueue([running], req("parity", params={})).action == "conflict"
