"""Pure scheduling logic (no I/O): due feeds, retry backoff, backfill windows, coalescing."""

from __future__ import annotations

import random
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

LIVE_KINDS = ("scheduled", "manual")

_RNG = random.SystemRandom().random


# ---- scheduler: which feeds are due ------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class FeedState:
    source_system_id: int
    source_system: str  # code
    entity: str
    is_enabled: bool
    retired_at: datetime | None
    paused_until: datetime | None
    expected_interval: timedelta
    last_success_at: datetime | None
    has_active_job: bool  # a queued/running/paused scheduled or manual job exists
    # The feed's newest ENDED delta jobs (scheduled and manual, never backfill/shadow/parity), newest
    # first, at most a few: 'succeeded' | 'failed' | 'cancelled'. Empty = none yet.
    recent_job_statuses: tuple[str, ...] = ()
    # Seconds since the newest of them ended, on the DATABASE clock (None = none yet).
    last_job_age_s: float | None = None


def consecutive_failed_jobs(statuses: Sequence[str]) -> int:
    """How many of the newest ended jobs failed in a row (a success or a cancel ends the streak)."""
    n = 0
    for status in statuses:
        if status != "failed":
            break
        n += 1
    return n


def retry_hold_s(feed: FeedState, base_s: float, cap_s: float) -> float:
    """How long after its last ended job a feed is held off from the scheduler (0 = not held).

    After a FAILED job: ``min(expected_interval, backoff)``, the backoff being ``base_s`` doubled
    per consecutive failed job (no jitter: due-ness stays deterministic) and capped at ``cap_s``.
    After a CANCELLED job (an operator's choice): ``min(expected_interval, base_s)``. A success
    resets it. Manual starts never ask."""
    if not feed.recent_job_statuses:
        return 0.0
    last = feed.recent_job_statuses[0]
    interval_s = feed.expected_interval.total_seconds()
    if last == "failed":
        n = consecutive_failed_jobs(feed.recent_job_statuses)
        return min(interval_s, min(cap_s, base_s * 2.0 ** max(n - 1, 0)))
    if last == "cancelled":
        return min(interval_s, base_s)
    return 0.0


def is_due_ignoring_hold(feed: FeedState, now: datetime) -> bool:
    """Due but for the hold-off: switched on, not retired or paused, no active job, and the last
    success older than ``expected_interval`` (or none)."""
    if not feed.is_enabled or feed.retired_at is not None or feed.has_active_job:
        return False
    if feed.paused_until is not None and feed.paused_until > now:
        return False
    return feed.last_success_at is None or feed.last_success_at + feed.expected_interval <= now


def held_off_s(feed: FeedState, retry_base_s: float = 30.0, retry_max_s: float = 3600.0) -> float:
    """Seconds of the hold-off still to run after the last failed or cancelled job (0 = not held),
    measured on the database clock: ``last_job_age_s`` against ``retry_hold_s``."""
    if feed.last_job_age_s is None:
        return 0.0
    return max(0.0, retry_hold_s(feed, retry_base_s, retry_max_s) - feed.last_job_age_s)


def is_due(
    feed: FeedState, now: datetime, retry_base_s: float = 30.0, retry_max_s: float = 3600.0
) -> bool:
    """Due: switched on, not retired or paused, no active job, the last success older than
    ``expected_interval`` (or none), and not inside the hold-off after a failed or cancelled job
    (``retry_hold_s``, measured on the database clock: ``last_job_age_s``)."""
    return is_due_ignoring_hold(feed, now) and held_off_s(feed, retry_base_s, retry_max_s) <= 0.0


def due_feeds(
    feeds: Iterable[FeedState],
    now: datetime,
    retry_base_s: float = 30.0,
    retry_max_s: float = 3600.0,
) -> list[FeedState]:
    """Enabled, not paused/retired feeds with no active job whose next load time has come."""
    return [f for f in feeds if is_due(f, now, retry_base_s, retry_max_s)]


# ---- maintenance -------------------------------------------------------------------------------


def maintenance_due(last_run: datetime | None, now: datetime) -> bool:
    """Daily maintenance runs once per UTC day: due when it never ran or the UTC date has moved on."""
    if last_run is None:
        return True
    return now.astimezone(UTC).date() > last_run.astimezone(UTC).date()


# ---- retries -----------------------------------------------------------------------------------


def backoff_delay(
    attempt: int, base_s: float, cap_s: float, rng: Callable[[], float] = _RNG
) -> timedelta:
    """Exponential backoff with jitter: ceiling = min(cap, base * 2^(attempt-1)); wait in
    [ceiling/2, ceiling]. ``attempt`` is the 1-based number of the attempt that just failed."""
    ceiling = min(cap_s, base_s * 2 ** max(attempt - 1, 0))
    return timedelta(seconds=ceiling / 2 + rng() * ceiling / 2)


@dataclass(frozen=True, slots=True)
class RetryDecision:
    requeue: bool
    not_before: datetime | None
    delay_s: float | None = None


def decide_retry(
    failed_attempts: int,
    max_attempts: int,
    now: datetime,
    base_s: float,
    cap_s: float,
    rng: Callable[[], float] = _RNG,
) -> RetryDecision:
    """``failed_attempts`` counts the run that just failed; ``max_attempts`` is how many failed
    attempts a job is allowed (claiming and pausing cost nothing)."""
    if failed_attempts >= max_attempts:
        return RetryDecision(False, None)
    delay = backoff_delay(failed_attempts, base_s, cap_s, rng)
    return RetryDecision(True, now + delay, delay.total_seconds())


# ---- backfill windows --------------------------------------------------------------------------


def next_window(
    window_from: datetime, window_to: datetime, cursor: datetime | None, chunk: timedelta
) -> tuple[datetime, datetime] | None:
    """The chunk [start, end) to walk next, or None when the window is finished.

    ``cursor`` is the checkpoint's window_cursor (start of the chunk in progress). Chunks are
    aligned from ``window_from`` so a resume reproduces the same boundaries.
    """
    if chunk <= timedelta(0):
        raise ValueError("chunk must be positive")
    start = cursor or window_from
    if start >= window_to:
        return None
    return start, min(start + chunk, window_to)


def plan_windows(
    window_from: datetime, window_to: datetime, chunk: timedelta
) -> list[tuple[datetime, datetime]]:
    out: list[tuple[datetime, datetime]] = []
    cursor: datetime | None = None
    while (w := next_window(window_from, window_to, cursor, chunk)) is not None:
        out.append(w)
        cursor = w[1]
    return out


# ---- coalescing a start request into an existing active job ------------------------------------


@dataclass(frozen=True, slots=True)
class ActiveJob:
    job_id: int
    kind: str
    status: str
    start_watermark: str | None = None
    window_from: datetime | None = None
    window_to: datetime | None = None
    params: Mapping[str, Any] = field(default_factory=dict)
    has_checkpoint: bool = False


@dataclass(frozen=True, slots=True)
class EnqueueRequest:
    kind: str
    start_watermark: str | None = None
    window_from: datetime | None = None
    window_to: datetime | None = None
    params: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class EnqueueDecision:
    action: Literal["create", "merge", "existing", "conflict"]
    job_id: int | None = None
    reason: str | None = None


def _conflict(job: ActiveJob, req: EnqueueRequest) -> str | None:
    """Why ``req`` is not equivalent to the active job (None = equivalent)."""
    if req.kind == "backfill":
        if (job.window_from, job.window_to) != (req.window_from, req.window_to):
            return "another backfill window is already active for this feed"
        return None
    if req.kind == "parity":
        if dict(job.params) != dict(req.params):
            return "a parity run with other sides, compare mode or key map is already active"
        return None
    w = req.start_watermark  # delta and shadow lanes
    if w is None or job.start_watermark == w:
        return None
    if job.status != "queued":
        return f"the active job is {job.status}; it cannot be restarted from another watermark"
    if job.start_watermark is not None:
        return "the active job starts from a different watermark"
    if job.has_checkpoint:
        return "the active job has already made progress; its start cannot change"
    return None


def plan_enqueue(active_in_lane: Sequence[ActiveJob], request: EnqueueRequest) -> EnqueueDecision:
    """One active job per feed and lane (live = scheduled+manual; backfill, shadow, parity apart).

    A start request while a job is already active never creates a second one, and only an
    EQUIVALENT request coalesces: a QUEUED job is merged into (priority bumped), a running or
    paused one is returned as is (the caller reports ``coalesced``). A request that differs (other
    backfill window, parity sides/mode/key map, start watermark) is a conflict.
    """
    if not active_in_lane:
        return EnqueueDecision("create")
    job = active_in_lane[0]
    if (reason := _conflict(job, request)) is not None:
        return EnqueueDecision("conflict", job.job_id, reason)
    if job.status == "queued":
        return EnqueueDecision("merge", job.job_id)
    return EnqueueDecision("existing", job.job_id)
