"""Job queue SQL (``landing.ingest_job``): enqueue/coalesce, claim with lease, heartbeat, retry,
reclaim after a crash, pause/resume/cancel.

No advisory locks (a transaction-mode pooler does not keep them): claiming is
``UPDATE ... WHERE job_id IN (SELECT ... FOR UPDATE SKIP LOCKED)`` and ownership is the lease.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

import structlog
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from cem.audit_actor import MAX_ACTOR_LENGTH
from cem.ingestion.errors import (
    ConflictingActiveJobError,
    IngestError,
    InvalidJobStateError,
    JobBusyError,
)
from cem.ingestion.scheduling import (
    ActiveJob,
    EnqueueRequest,
    FeedState,
    plan_enqueue,
)
from cem.ingestion.store import JobRow

_RETURNING = (
    "job_id, kind, source_system_id, "
    "(SELECT code FROM core.source_system s WHERE s.source_system_id = ingest_job.source_system_id) "
    "AS source_system, entity, status, priority, requested_by, start_watermark, window_from, "
    "window_to, attempts, max_attempts, lease_owner, control_request"
)

#: How many of a feed's newest delta jobs the hold-off probe reads (``ingest_job_feed_delta_idx``, the partial index of the delta lane): enough
#: for the backoff to reach ``ingest_retry_max_s`` with the default settings (30 s base, 3600 s cap).
RECENT_JOBS = 16
_FEED_STATES = text(
    "SELECT f.source_system_id, ss.code AS source_system, f.entity, f.is_enabled, f.retired_at, f.paused_until, "
    "f.expected_interval, ls.finished_at AS last_success_at, "
    "EXISTS (SELECT 1 FROM landing.ingest_job j WHERE j.source_system_id = f.source_system_id "
    "AND j.entity = f.entity AND j.lane = 'delta' "
    "AND j.status IN ('queued','running','paused')) AS has_active_job, "
    "rj.statuses AS recent_job_statuses, "
    # The age of the newest ended job on the DATABASE clock (the scheduler's own clock may differ).
    "EXTRACT(EPOCH FROM now() - rj.last_finished_at)::double precision AS last_job_age_s "
    "FROM landing.feed f JOIN core.source_system ss USING (source_system_id) "
    # Same rule as landing.v_feed_health (0003): a backfill never makes a feed current, a
    # 'stopped' batch is not a success, and a row without finished_at never wins (NULLS LAST, which
    # load_batch_last_success_idx serves).
    "LEFT JOIN LATERAL (SELECT b.finished_at FROM landing.load_batch b "
    "WHERE b.source_system_id = f.source_system_id AND b.entity = f.entity "
    "AND b.status = 'succeeded' AND b.load_kind <> 'backfill' "
    "ORDER BY b.finished_at DESC NULLS LAST LIMIT 1) ls ON true "
    # The feed's newest delta jobs (scheduled and manual; never backfill, shadow or parity), newest
    # first: the retry hold-off. ingest_job_feed_delta_idx (source_system_id, entity, created_at DESC,
    # job_id DESC) serves the inner LIMIT, so the probe reads at most RECENT_JOBS rows per feed.
    "LEFT JOIN LATERAL (SELECT array_agg(r.status ORDER BY r.created_at DESC, r.job_id DESC) AS statuses, "
    "(array_agg(r.finished_at ORDER BY r.created_at DESC, r.job_id DESC))[1] AS last_finished_at "
    "FROM (SELECT j.status, j.finished_at, j.created_at, j.job_id FROM landing.ingest_job j "
    "WHERE j.source_system_id = f.source_system_id AND j.entity = f.entity AND j.lane = 'delta' "
    "ORDER BY j.created_at DESC, j.job_id DESC LIMIT " + str(RECENT_JOBS) + ") r "
    "WHERE r.status IN ('succeeded','failed','cancelled')) rj ON true "
    # A fixed order: two scheduler ticks that visit the feeds in different orders could deadlock on
    # each other's uncommitted inserts (the insert wait is not bounded).
    "ORDER BY f.source_system_id, f.entity"
)
_INSERT_JOB = text(
    "INSERT INTO landing.ingest_job (kind, source_system_id, entity, priority, requested_by, "
    "start_watermark, window_from, window_to, max_attempts, params, not_before) "
    "VALUES (:kind, :ssid, :entity, :priority, :requested_by, :start_watermark, :window_from, "
    ":window_to, :max_attempts, CAST(:params AS jsonb), now()) "
    "ON CONFLICT (source_system_id, entity, lane) WHERE status IN ('queued','running','paused') "
    "DO NOTHING RETURNING job_id"
)
# The lane's active row. ``enqueue`` reads it WITHOUT a lock first (a worker's gate holds the row
# lock for a whole page, slice or sweep unit, and a start must not queue behind that to be told
# "already running"), and locks it only to MERGE into a queued row (a queued row is never held by a
# unit, only briefly by another enqueuer or a claim). FOR NO KEY UPDATE, not FOR UPDATE: the lock only
# has to serialise two enqueuers of one lane (they conflict with each other and with the worker's
# gate, which holds the same mode) and fence a concurrent merge; nothing here changes a key column,
# so blocking FOR KEY SHARE (the foreign-key checks of ingest_checkpoint / ingest_job_control
# inserts) is unneeded. When the lane has no active row nothing is locked: the partial unique index
# and ON CONFLICT DO NOTHING in _INSERT_JOB decide, and the loop in ``enqueue`` re-reads.
_ACTIVE_IN_LANE_SQL = (
    "SELECT job_id, kind, status, start_watermark, window_from, window_to, params, "
    "(status = 'running' AND lease_until < now()) AS lease_expired, "
    "EXISTS (SELECT 1 FROM landing.ingest_checkpoint c WHERE c.job_id = ingest_job.job_id) "
    "AS has_checkpoint FROM landing.ingest_job "
    "WHERE source_system_id = :ssid AND entity = :entity AND lane = "
    "(CASE WHEN CAST(:kind AS text) IN ('scheduled','manual') THEN 'delta' ELSE CAST(:kind AS text) END) "
    "AND status IN ('queued','running','paused')"
)
_ACTIVE_IN_LANE = text(_ACTIVE_IN_LANE_SQL)
_ACTIVE_IN_LANE_LOCKED = text(_ACTIVE_IN_LANE_SQL + " FOR NO KEY UPDATE")
_GET_LOCK_TIMEOUT = text("SELECT current_setting('lock_timeout')")
_SET_LOCK_TIMEOUT = text("SELECT set_config('lock_timeout', :value, true)")
#: How long a MERGE waits for a queued row's lock per try, and how many probes ``enqueue`` makes
#: (a lost insert race or a lock timeout costs one): the merge waits about ``ENQUEUE_TRIES *
#: ENQUEUE_LOCK_TIMEOUT`` in all, then ``JobBusyError`` (409 ``job_busy``). Creating a job is not
#: bounded: it may wait behind another start's or a scheduler tick's uncommitted insert.
ENQUEUE_LOCK_TIMEOUT = "500ms"
ENQUEUE_TRIES = 4
_BUSY_MSG = "the feed's queued job is locked by another transaction; retry"
_TIMED_OUT = object()  # ``JobStore._bounded``: the lock wait ran out
# The original requester stays; only an equivalent request ever gets here (see plan_enqueue). The
# row is already locked (_ACTIVE_IN_LANE_LOCKED), so ``old`` and the UPDATE see the same row. Returns the
# NAMES of the fields the merge changed (never values: a watermark can be a source value); empty =
# a pure no-op coalesce, which is not recorded.
_MERGE = text(
    "WITH old AS (SELECT job_id, kind, priority, start_watermark, not_before FROM landing.ingest_job "
    "WHERE job_id = :job_id AND status = 'queued'), "
    "upd AS (UPDATE landing.ingest_job SET "
    "kind = CASE WHEN lane = 'delta' AND (CAST(:kind AS text) = 'manual' "
    "OR CAST(:start_watermark AS text) IS NOT NULL) THEN 'manual' ELSE kind END, "
    "priority = GREATEST(priority, :priority), "
    "start_watermark = COALESCE(start_watermark, CAST(:start_watermark AS text)), "
    "not_before = CASE WHEN not_before > clock_timestamp() THEN now() ELSE not_before END "
    "WHERE job_id = :job_id AND status = 'queued' "
    "RETURNING job_id, kind, priority, start_watermark, not_before) "
    "SELECT array_remove(ARRAY[CASE WHEN o.kind IS DISTINCT FROM u.kind THEN 'kind' END, "
    "CASE WHEN o.priority IS DISTINCT FROM u.priority THEN 'priority' END, "
    "CASE WHEN o.start_watermark IS DISTINCT FROM u.start_watermark THEN 'start_watermark' END, "
    "CASE WHEN o.not_before IS DISTINCT FROM u.not_before THEN 'not_before' END], NULL) "
    "AS changed FROM old o JOIN upd u USING (job_id)"
)
# Due, enabled, not retired and not paused feeds only: a job of a feed that is switched off waits
# queued (no attempt, no cost). FOR UPDATE OF j: the feed row is never locked.
_DUE = (
    "FROM landing.ingest_job j JOIN landing.feed f ON f.source_system_id = j.source_system_id "
    "AND f.entity = j.entity WHERE j.status = 'queued' AND j.not_before <= now() "
    "AND j.job_id <> ALL(CAST(:exclude_ids AS bigint[])) "  # a bundle's live jobs are never offered
    "AND f.is_enabled AND f.retired_at IS NULL "
    "AND (f.paused_until IS NULL OR f.paused_until <= now())"
)
_CLAIM = text(
    "WITH anchor AS (SELECT j.source_system_id " + _DUE + " "
    "ORDER BY j.priority DESC, j.not_before, j.job_id LIMIT 1 FOR UPDATE OF j SKIP LOCKED) "
    "UPDATE landing.ingest_job SET status = 'running', lease_owner = :owner, "
    "lease_until = now() + make_interval(secs => CAST(:lease_s AS double precision)), "
    "started_at = COALESCE(started_at, now()) "  # claiming costs no attempt
    "WHERE job_id IN (SELECT j.job_id " + _DUE + " "
    "AND j.source_system_id = (SELECT source_system_id FROM anchor) "
    "ORDER BY j.priority DESC, j.not_before, j.job_id FOR UPDATE OF j SKIP LOCKED LIMIT :n) "
    f"RETURNING {_RETURNING}"
)
# One named job, claimed by the caller that just created it (``cem ingest run``): the same lease
# fields as _CLAIM, without its due / feed-state conditions (the creator holds
# the row's transaction, so no worker can have claimed it first). ``start_job`` refused a feed that
# is switched off or retired; a feed paused until a future time (``paused_until``) is NOT refused
# and is not checked here, so ``cem ingest run`` loads it, as the direct run it replaces did.
_CLAIM_ONE = text(
    "UPDATE landing.ingest_job SET status = 'running', lease_owner = :owner, "
    "lease_until = now() + make_interval(secs => CAST(:lease_s AS double precision)), "
    "started_at = COALESCE(started_at, now()) "
    "WHERE job_id = :job_id AND status = 'queued' "
    f"RETURNING {_RETURNING}"
)
# Leaving 'running' for any non-running state clears the lease; a control request that arrived while
# the run was going is applied now (pause -> paused, cancel -> cancelled), never carried. The
# request is first written to the control log as 'honoured' (actor = the operator who asked); see
# _HONOURED, which every statement using this fragment starts with.
_APPLY_REQUEST = (
    "status = CASE control_request WHEN 'cancel' THEN 'cancelled' WHEN 'pause' THEN 'paused' "
    "ELSE 'queued' END, "
    "finished_at = CASE WHEN control_request = 'cancel' THEN now() END, "
    "control_request = NULL, control_requested_by = NULL"
)
# One 'honoured' row for a pending request about to be applied, taken from the (locked) job row.
# ``{src}`` is the CTE named ``old``; ``{when}`` narrows it to the requests actually applied.
_HONOURED = (
    "hon AS (INSERT INTO landing.ingest_job_control (job_id, action, outcome, actor) "
    "SELECT job_id, control_request, 'honoured', "
    "COALESCE(NULLIF(control_requested_by, ''), 'unknown') "
    "FROM old WHERE control_request IS NOT NULL{when}) "
)
# The opposite: a pending request that is cleared WITHOUT taking effect (the job failed, or ran out
# of attempts on a reclaim) is logged as 'dropped' (actor = the requester), so the log never shows a
# 'requested' row with no ending. Same CTE contract as _HONOURED.
_DROPPED = (
    "drp AS (INSERT INTO landing.ingest_job_control (job_id, action, outcome, actor) "
    "SELECT job_id, control_request, 'dropped', "
    "COALESCE(NULLIF(control_requested_by, ''), 'unknown') "
    "FROM old WHERE control_request IS NOT NULL{when}) "
)
# Crash recovery. A reclaimed lease is a crashed run: it costs an attempt. Rows locked by a live
# page transaction are skipped (the run is alive); they are reclaimed on a later pass.
_RECLAIM = text(
    "WITH old AS (SELECT job_id, control_request, control_requested_by, attempts, max_attempts "
    "FROM landing.ingest_job WHERE status = 'running' AND lease_until < now() "
    # A refill passes its slot's owner and the bundle's LIVE job ids: those rows belong to jobs its own
    # tasks are still running (fenced by the heartbeat / gate), never reclaimed and claimed straight
    # back as a second run. The slot's other lapsed rows (crashed, lost, a failed release) are not
    # excluded: they are reclaimed once their lease expires.
    "AND (CAST(:live_owner AS text) IS NULL OR lease_owner IS DISTINCT FROM "
    "CAST(:live_owner AS text) OR job_id <> ALL(CAST(:live_ids AS bigint[]))) "
    "FOR UPDATE SKIP LOCKED), "
    # A pause is dropped, not honoured, when the attempts ran out (the job fails instead).
    + _HONOURED.format(when=" AND (control_request = 'cancel' OR attempts + 1 < max_attempts)")
    + ", "
    + _DROPPED.format(when=" AND control_request = 'pause' AND attempts + 1 >= max_attempts")
    + "UPDATE landing.ingest_job SET attempts = attempts + 1, "
    "status = CASE WHEN control_request = 'cancel' THEN 'cancelled' "
    "WHEN attempts + 1 >= max_attempts THEN 'failed' "
    "WHEN control_request = 'pause' THEN 'paused' ELSE 'queued' END, "
    "lease_owner = NULL, lease_until = NULL, last_error = 'worker lease expired', "
    "not_before = now(), "
    "finished_at = CASE WHEN control_request = 'cancel' OR attempts + 1 >= max_attempts "
    "THEN now() END, control_request = NULL, control_requested_by = NULL "
    "WHERE job_id IN (SELECT job_id FROM old) "
    "RETURNING job_id"
)
_CLOSE_DEAD_BATCHES = text(
    # clock_timestamp(), never now(): this transaction can be older than a batch another one started,
    # and load_batch_check1 (migration 0003) requires finished_at >= started_at.
    "UPDATE landing.load_batch SET status = 'failed', finished_at = GREATEST(clock_timestamp(), started_at), "
    "error = 'worker lease expired' WHERE status = 'running' AND load_batch_id IN "
    "(SELECT jb.load_batch_id FROM landing.ingest_job_batch jb "
    "WHERE jb.job_id = ANY(CAST(:ids AS bigint[])))"
)
# Heartbeat never waits: the page transaction holds a row lock on its job row (and renews the lease
# itself when due, see LandingStore.job_control), and a renewal that queued behind it would also hold
# locks on siblings. A locked row is skipped and re-read below.
_HEARTBEAT = text(
    "UPDATE landing.ingest_job SET "
    "lease_until = now() + make_interval(secs => CAST(:lease_s AS double precision)) "
    "WHERE job_id = ANY(CAST(:ids AS bigint[])) AND lease_owner = :owner AND status = 'running' "
    "AND job_id IN (SELECT job_id FROM landing.ingest_job "
    "WHERE job_id = ANY(CAST(:ids AS bigint[])) AND lease_owner = :owner AND status = 'running' "
    "FOR NO KEY UPDATE SKIP LOCKED) RETURNING job_id"
)
# No lease_until test: a row skipped above is locked by its own unit, whose committed lease may have
# run out while the unit works (a unit can outlast the lease). Ownership is fenced by the gate: after
# a reclaim the owner changes and the next gate returns no row (lost).
_STILL_OURS = text(
    "SELECT job_id FROM landing.ingest_job "
    "WHERE job_id = ANY(CAST(:ids AS bigint[])) AND lease_owner = :owner AND status = 'running'"
)
# A failed run costs an attempt.
# The UPDATEs select their row FROM ``old``: that makes ``old`` (FOR UPDATE) run before the UPDATE
# (a row the same statement already changed is skipped by FOR UPDATE, which would lose the
# 'honoured' row), and the request it logs is the one the UPDATE applies.
_OLD_OWNED = (
    "old AS (SELECT job_id, control_request, control_requested_by FROM landing.ingest_job "
    "WHERE job_id = :job_id AND lease_owner = :owner AND status = 'running' FOR UPDATE), "
)
_REQUEUE = text(
    "WITH " + _OLD_OWNED + _HONOURED.format(when="") + "UPDATE landing.ingest_job SET "
    "attempts = attempts + 1, lease_owner = NULL, lease_until = NULL, "
    "not_before = now() + make_interval(secs => CAST(:delay_s AS double precision)), "
    "last_error = :error, " + _APPLY_REQUEST + " "
    "WHERE job_id IN (SELECT job_id FROM old) RETURNING job_id"
)
# A run that could not start for a transient reason that is not the job's fault (its shadow
# partition's lock timed out behind a purge): back to 'queued' after a delay, NO attempt counted,
# and a pending pause / cancel request is applied like on any release. Owner-fenced.
_DEFER = text(
    "WITH " + _OLD_OWNED + _HONOURED.format(when="") + "UPDATE landing.ingest_job SET "
    "lease_owner = NULL, lease_until = NULL, "
    "not_before = now() + make_interval(secs => CAST(:delay_s AS double precision)), "
    "last_error = :error, " + _APPLY_REQUEST + " "
    "WHERE job_id IN (SELECT job_id FROM old) RETURNING job_id"
)
# Shutdown / feed paused before the run started: nothing ran, nothing is counted.
_RELEASE = text(
    "WITH " + _OLD_OWNED + _HONOURED.format(when="") + "UPDATE landing.ingest_job SET "
    "lease_owner = NULL, lease_until = NULL, " + _APPLY_REQUEST + " "
    "WHERE job_id IN (SELECT job_id FROM old)"
)
# Shutdown cancel: the same owner-fenced, cost-free release, RETURNING the job so the caller knows
# the release matched (see JobStore.release_after_cancel).
_RELEASE_RETURNING = text(
    "WITH " + _OLD_OWNED + _HONOURED.format(when="") + "UPDATE landing.ingest_job SET "
    "lease_owner = NULL, lease_until = NULL, " + _APPLY_REQUEST + " "
    "WHERE job_id IN (SELECT job_id FROM old) RETURNING job_id"
)
_CLOSE_CANCELLED_BATCHES = text(
    # clock_timestamp(): see _CLOSE_DEAD_BATCHES. 'stopped', not 'failed': a shutdown is not a
    # failure of the feed and must not count in v_feed_health.consecutive_failures.
    "UPDATE landing.load_batch SET status = 'stopped', finished_at = GREATEST(clock_timestamp(), started_at), "
    "error = 'worker shutdown' WHERE status = 'running' AND load_batch_id IN "
    "(SELECT jb.load_batch_id FROM landing.ingest_job_batch jb WHERE jb.job_id = :job_id)"
)
# A failed run (requeue or fail): any batch of the job still 'running' is closed 'failed' in the
# same transaction. The runner closes its own batch, but after a lost commit acknowledgement (a
# backfill chunk roll or a full_compare restart closes one batch and opens the next in one commit)
# it can hold the OLD batch id and never close the new one.
_CLOSE_FAILED_RUN_BATCHES = text(
    "UPDATE landing.load_batch SET status = 'failed', finished_at = GREATEST(clock_timestamp(), started_at), "
    "error = 'run failed before the batch was closed' WHERE status = 'running' AND "
    "load_batch_id IN (SELECT jb.load_batch_id FROM landing.ingest_job_batch jb "
    "WHERE jb.job_id = :job_id)"
)
_FAIL = text(
    "WITH " + _OLD_OWNED + _DROPPED.format(when="") + "UPDATE landing.ingest_job SET "
    "status = 'failed', attempts = attempts + 1, lease_owner = NULL, lease_until = NULL, "
    "control_request = NULL, control_requested_by = NULL, last_error = :error, "
    "finished_at = clock_timestamp() "
    "WHERE job_id IN (SELECT job_id FROM old) RETURNING job_id"
)
# A cancel replacing a pending pause: the pause is logged as 'dropped' first.
_DROP_PAUSE = text(
    "WITH old AS (SELECT job_id, control_request, control_requested_by FROM landing.ingest_job "
    "WHERE job_id = :job_id), "
    + _DROPPED.format(when=" AND control_request = 'pause'")
    + "SELECT 1"
)
_GET = text(f"SELECT {_RETURNING} FROM landing.ingest_job WHERE job_id = :job_id")
# FOR NO KEY UPDATE like the rest of the module: every statement under this lock (control's
# UPDATEs of status, control_request, control_requested_by, not_before and the control-log INSERT)
# leaves the key columns alone and nothing deletes the row, so FOR KEY SHARE (the foreign-key checks
# of ingest_checkpoint / ingest_job_control / ingest_job_batch inserts) need not be blocked.
_GET_LOCK = text(
    f"SELECT {_RETURNING} FROM landing.ingest_job WHERE job_id = :job_id FOR NO KEY UPDATE"
)
_LOCK_TIMEOUT = text("SET LOCAL lock_timeout = '2s'")

ControlAction = Literal["pause", "resume", "cancel"]
ControlStep = Literal[
    "noop",
    "pause_queued",
    "request_pause",
    "cancel_now",
    "request_cancel",
    "resume_paused",
    "clear_pause_request",
]

_PAST = {"pause": "paused", "resume": "resumed", "cancel": "cancelled"}

ControlOutcome = Literal["applied", "requested", "honoured", "noop", "refused", "dropped"]
MAX_REQUEST_ID_LENGTH = 128  # ingest_job_control CHECK

_RECORD_CONTROL = text(
    "INSERT INTO landing.ingest_job_control (job_id, action, outcome, actor, error_code, request_id, "
    "changed_fields) VALUES (:job_id, :action, :outcome, :actor, :error_code, :request_id, "
    "CAST(:changed_fields AS text[]))"
)
_STEP_OUTCOME: dict[str, ControlOutcome] = {
    "noop": "noop",
    "request_pause": "requested",
    "request_cancel": "requested",
}


async def record_control(
    conn: AsyncConnection,
    job_id: int,
    action: str,
    outcome: str,
    actor: str,
    *,
    error_code: str | None = None,
    request_id: str | None = None,
    changed_fields: Sequence[str] | None = None,
) -> None:
    """Append one row to the job control log (``landing.ingest_job_control``) on ``conn``, in the
    caller's transaction. ``request_id`` defaults to the one bound in the structlog context (the API
    request). An empty actor is stored as ``unknown``. An actor over 200 characters or a request id
    over 128 (the table's CHECKs) is refused with ``ValueError``, never clipped: a clipped actor
    would name somebody else. ``error_code`` is required exactly for ``refused``, and
    ``changed_fields`` (field NAMES, never values) exactly for ``merge``."""
    if request_id is None:
        bound = structlog.contextvars.get_contextvars().get("request_id")
        request_id = str(bound) if bound else None
    if len(actor) > MAX_ACTOR_LENGTH:
        raise ValueError(f"actor is longer than {MAX_ACTOR_LENGTH} characters")
    if request_id is not None and len(request_id) > MAX_REQUEST_ID_LENGTH:
        raise ValueError(f"request_id is longer than {MAX_REQUEST_ID_LENGTH} characters")
    await conn.execute(
        _RECORD_CONTROL,
        {
            "job_id": job_id,
            "action": action,
            "outcome": outcome,
            "actor": actor or "unknown",
            "error_code": error_code,
            "request_id": request_id,
            "changed_fields": list(changed_fields) if changed_fields is not None else None,
        },
    )


def control_plan(
    action: ControlAction, status: str, control_request: str | None, kind: str | None = None
) -> ControlStep:
    """What to do for a pause/resume/cancel request given the job's state (pure).

    A running job is never stopped from outside: a request is recorded (``control_request``) and
    the runner honours it between pages. Terminal jobs refuse everything; repeats are no-ops. A
    request found on a queued job is stale (the run it was for has ended): resume clears it and
    cancel cancels regardless. A parity job can be cancelled but not paused (its compare has no
    resume point to stop at).
    """
    if status in ("succeeded", "failed", "cancelled"):
        if action == "cancel" and status == "cancelled":
            return "noop"
        raise InvalidJobStateError(f"job is {status}; it cannot be {_PAST[action]}")
    if action == "pause":
        if kind == "parity":
            raise InvalidJobStateError("a parity job cannot be paused; cancel it instead")
        if status == "queued":
            return "pause_queued"  # also drops a stale request
        if status == "paused" or control_request == "pause":
            return "noop"
        if control_request == "cancel":
            raise InvalidJobStateError("job is being cancelled")
        return "request_pause"
    if action == "cancel":
        if status == "queued" or status == "paused":
            return "cancel_now"
        return "noop" if control_request == "cancel" else "request_cancel"
    # resume
    if status == "paused":
        return "resume_paused"
    if status == "queued":
        return "clear_pause_request" if control_request is not None else "noop"
    if control_request == "pause":
        return "clear_pause_request"
    if control_request is None:
        return "noop"
    raise InvalidJobStateError("job is being cancelled; it cannot be resumed")


@dataclass(frozen=True, slots=True)
class ControlResult:
    """What ``JobStore.control`` did. ``job`` is None for an unknown job (nothing is logged: the log
    has an FK to the job). ``error`` is a refusal: it was recorded as a 'refused' row, which only
    survives if the caller commits, so the caller raises it AFTER the transaction."""

    job: JobRow | None
    outcome: ControlOutcome
    error: IngestError | None = None


def _refusal_message(job_id: int, status: str, lease_expired: bool) -> str:
    """Why a run was refused, and (value-free) what clears the lane, using real commands."""
    msg = f"job {job_id} ({status}) already holds this feed's lane; nothing was started"
    if status == "queued":
        return f"{msg}. `cem ingest cancel {job_id}` frees the lane without a worker"
    if status == "running" and lease_expired:
        return (
            f"{msg}. Its lease has expired (the process that ran it is gone): "
            "`cem ingest worker --once` reclaims it (back to queued, or failed when its attempts "
            f"are used up); if it is then still queued, `cem ingest cancel {job_id}` frees the lane"
        )
    if status == "paused":
        return (
            f"{msg}. `cem ingest resume {job_id}` only queues it for a worker; "
            f"`cem ingest cancel {job_id}` frees the lane without one"
        )
    return msg


def _active_jobs(rows: Sequence[Any]) -> list[ActiveJob]:
    return [
        ActiveJob(
            r["job_id"],
            r["kind"],
            r["status"],
            r["start_watermark"],
            r["window_from"],
            r["window_to"],
            r["params"] or {},
            bool(r["has_checkpoint"]),
        )
        for r in rows
    ]


@dataclass(frozen=True, slots=True)
class EnqueueResult:
    job_id: int
    created: bool
    coalesced: bool
    status: str
    #: Names of the queued job's fields a merge changed (kind, priority, start_watermark,
    #: not_before); empty unless the request merged into a queued job and changed it. Never values.
    merged_fields: tuple[str, ...] = ()


class JobStore:
    def __init__(self, conn: AsyncConnection) -> None:
        self.conn = conn

    # ---- scheduler ---------------------------------------------------------------------------

    async def feed_states(self) -> list[FeedState]:
        rows = (await self.conn.execute(_FEED_STATES)).mappings().all()
        return [
            FeedState(
                **{k: v for k, v in r.items() if k != "recent_job_statuses"},
                recent_job_statuses=tuple(r["recent_job_statuses"] or ()),
            )
            for r in rows
        ]

    # ---- enqueue -----------------------------------------------------------------------------

    async def enqueue(
        self,
        *,
        kind: str,
        source_system_id: int,
        entity: str,
        requested_by: str,
        priority: int = 100,
        start_watermark: str | None = None,
        window_from: datetime | None = None,
        window_to: datetime | None = None,
        max_attempts: int = 5,
        params: dict[str, Any] | None = None,
        lock_tries: int = ENQUEUE_TRIES,
        refuse_active: bool = False,
    ) -> EnqueueResult:
        """Create a job, or coalesce into the feed's active job in the same lane.

        Only an EQUIVALENT request coalesces (same watermark, backfill window, or parity ``params``);
        another one raises ``ConflictingActiveJobError``. The lane's active row is read WITHOUT a
        lock, so ``existing`` and ``conflict`` answers never wait behind a worker's page; a merge into
        a queued row takes its row lock, waiting at most ``ENQUEUE_LOCK_TIMEOUT`` per try; once
        ``lock_tries`` (default ``ENQUEUE_TRIES``) of those timed out it raises ``JobBusyError``.
        Probes after a lost insert are separate (at most ``ENQUEUE_TRIES`` probes in all). Creating
        a job is not bounded: it waits behind another transaction's uncommitted insert in the lane
        (another start, a scheduler tick), then answers as for any active job (coalesce, conflict,
        or a new job if that insert rolled back). A merge keeps the original requester, and when
        it changes the job (``EnqueueResult.merged_fields``) it appends a 'merge' row to the control
        log in the same transaction (actor = ``requested_by``).

        ``refuse_active``: never coalesce. Any active job in the lane (queued, running or paused,
        equivalent or not) raises ``ConflictingActiveJobError`` naming it, and nothing is written
        (no merge): for a caller that must be the only one running in the lane.
        """
        body = params or {}
        sql_params: dict[str, Any] = {
            "kind": kind,
            "ssid": source_system_id,
            "entity": entity,
            "priority": priority,
            "requested_by": requested_by,
            "start_watermark": start_watermark,
            "window_from": window_from,
            "window_to": window_to,
            "max_attempts": max_attempts,
            "params": json.dumps(body, sort_keys=True),
        }
        request = EnqueueRequest(kind, start_watermark, window_from, window_to, body)
        timeouts = 0
        for _ in range(ENQUEUE_TRIES):
            # 1. A plain snapshot: never waits for a worker's row lock.
            active = (await self.conn.execute(_ACTIVE_IN_LANE, sql_params)).mappings().all()
            decision = plan_enqueue(_active_jobs(active), request)
            if refuse_active and decision.action != "create":
                assert decision.job_id is not None  # noqa: S101
                holder = next(r for r in active if r["job_id"] == decision.job_id)
                raise ConflictingActiveJobError(
                    _refusal_message(
                        decision.job_id, holder["status"], bool(holder["lease_expired"])
                    ),
                    decision.job_id,
                )
            if decision.action == "merge":
                # 2. Only a merge writes to the row: take its lock (bounded) and plan again on what
                # is really there (a claim or another merge may have got in first).
                locked = await self._bounded(
                    _ACTIVE_IN_LANE_LOCKED, sql_params, lambda result: result.mappings().all()
                )
                if locked is _TIMED_OUT:
                    timeouts += 1  # still locked: probe again (the row may have moved on)
                    if timeouts >= lock_tries:
                        raise JobBusyError(_BUSY_MSG)
                    continue
                active = locked
                decision = plan_enqueue(_active_jobs(active), request)
            if decision.action == "create":
                # Not bounded: behind another transaction's uncommitted insert in the lane (another
                # start, a scheduler tick) this waits until it ends, then does nothing (the unique
                # index) and the next probe answers as for any active job.
                inserted = (await self.conn.execute(_INSERT_JOB, sql_params)).scalar_one_or_none()
                if inserted is not None:
                    return EnqueueResult(int(inserted), True, False, "queued")
                continue  # a concurrent insert won: the unique index says so; probe again
            assert decision.job_id is not None  # noqa: S101
            if decision.action == "conflict":
                raise ConflictingActiveJobError(
                    decision.reason or "conflicts with the active job", decision.job_id
                )
            if decision.action == "merge":
                row = (
                    await self.conn.execute(_MERGE, {**sql_params, "job_id": decision.job_id})
                ).first()
                changed = tuple(row[0]) if row is not None and row[0] else ()
                if changed:  # in the merge's transaction; a no-op coalesce writes nothing
                    await record_control(
                        self.conn, decision.job_id, "merge", "applied", requested_by,
                        changed_fields=changed,
                    )  # fmt: skip
                return EnqueueResult(decision.job_id, False, True, "queued", changed)
            status = next(r["status"] for r in active if r["job_id"] == decision.job_id)
            return EnqueueResult(decision.job_id, False, True, str(status))
        if timeouts:
            raise JobBusyError(_BUSY_MSG)
        raise IntegrityError("enqueue", {}, Exception("could not enqueue after retry"))

    async def _bounded(
        self, statement: Any, sql_params: dict[str, Any], fetch: Callable[[Any], Any]
    ) -> Any:
        """Run ``statement`` and return ``fetch(result)``, waiting for a lock at most
        ``ENQUEUE_LOCK_TIMEOUT``; ``_TIMED_OUT`` when it timed out (SQLSTATE 55P03). The timeout is
        transaction-local and restored afterwards (the rest of the caller's transaction keeps its
        own); it runs in a savepoint, so the transaction stays usable."""
        previous = (await self.conn.execute(_GET_LOCK_TIMEOUT)).scalar_one()
        try:
            async with self.conn.begin_nested():
                await self.conn.execute(_SET_LOCK_TIMEOUT, {"value": ENQUEUE_LOCK_TIMEOUT})
                got = fetch(await self.conn.execute(statement, sql_params))
        except DBAPIError as exc:
            if _is_lock_timeout(exc):
                return _TIMED_OUT  # the savepoint's rollback also undid the SET LOCAL
            raise
        await self.conn.execute(_SET_LOCK_TIMEOUT, {"value": previous})
        return got

    # ---- worker ------------------------------------------------------------------------------

    async def reclaim_expired(
        self, live_owner: str | None = None, live_ids: Sequence[int] = ()
    ) -> list[int]:
        """Crash recovery: expired leases (database clock) go back to 'queued' (or 'failed' when
        attempts ran out; a pending pause/cancel is applied) and each costs an attempt. Only then
        are the dead runs' still-'running' load batches closed, for exactly the reclaimed jobs.
        ``live_owner`` + ``live_ids`` leave the rows of that owner whose job id is in ``live_ids``
        alone (a bundle's refill: those jobs are still running in this process and are left to the
        heartbeat fence); every other lapsed row, the owner's abandoned ones included, is reclaimed."""
        params = {"live_owner": live_owner, "live_ids": [int(i) for i in live_ids]}
        ids = [int(r[0]) for r in await self.conn.execute(_RECLAIM, params)]
        if ids:
            await self.conn.execute(_CLOSE_DEAD_BATCHES, {"ids": ids})
        return ids

    async def claim(
        self, owner: str, lease_s: float, limit: int, exclude_ids: Sequence[int] = ()
    ) -> list[JobRow]:
        """Claim up to ``limit`` due jobs of ONE source system (the system of the highest-priority
        due job), highest priority first. Jobs of a disabled, retired or paused feed are skipped;
        claiming costs no attempt. The worker uses it both for a new bundle and to refill the places
        of a running one (any system: the bundle's source limits live in the ``SessionPool``).
        ``exclude_ids`` (a refill: the bundle's live jobs) are never returned."""
        params: dict[str, Any] = {
            "owner": owner,
            "lease_s": lease_s,
            "n": limit,
            "exclude_ids": [int(i) for i in exclude_ids],
        }
        rows = (await self.conn.execute(_CLAIM, params)).mappings().all()
        jobs = [JobRow.from_mapping(r) for r in rows]
        return sorted(jobs, key=lambda j: (-j.priority, j.job_id))

    async def claim_job(self, job_id: int, owner: str, lease_s: float) -> JobRow | None:
        """Claim ONE queued job by id (the caller created it, in this transaction or just before):
        running under ``owner``'s lease, no attempt counted. None when it is not queued any more."""
        row = (
            (
                await self.conn.execute(
                    _CLAIM_ONE, {"job_id": job_id, "owner": owner, "lease_s": lease_s}
                )
            )
            .mappings()
            .first()
        )
        return JobRow.from_mapping(row) if row else None

    async def heartbeat(self, owner: str, job_ids: Sequence[int], lease_s: float) -> set[int]:
        """Renew the leases; returns the jobs still ours. A row locked by a page transaction is
        skipped (busy, still ours, renewed next beat); only a changed owner or a status that left
        'running' is lost."""
        ids = list(job_ids)
        await self.conn.execute(_HEARTBEAT, {"owner": owner, "ids": ids, "lease_s": lease_s})
        rows = await self.conn.execute(_STILL_OURS, {"owner": owner, "ids": ids})
        return {int(r[0]) for r in rows}

    async def requeue(self, job_id: int, owner: str, delay_s: float, error: str | None) -> bool:
        """A failed run, to retry after ``delay_s`` (database clock): costs an attempt. Only when
        that matched (we still own the job), and in the same transaction, every load batch of the
        job still 'running' is closed 'failed'. Returns whether the owner fence matched."""
        matched = (
            await self.conn.execute(
                _REQUEUE, {"job_id": job_id, "owner": owner, "delay_s": delay_s, "error": error}
            )
        ).first()
        if matched is None:
            return False
        await self.conn.execute(_CLOSE_FAILED_RUN_BATCHES, {"job_id": job_id})
        return True

    async def defer(self, job_id: int, owner: str, delay_s: float, error: str | None) -> bool:
        """Put a job whose run could not start (through no fault of its own) back to 'queued' to try
        again after ``delay_s`` (database clock), counting NO attempt: a long maintenance step
        (a purge's DETACH ... CONCURRENTLY) only delays it, never burns ``max_attempts``. Owner-
        fenced; any load batch of the job still 'running' is closed 'failed' as in ``requeue``. Returns whether the owner fence matched."""
        matched = (
            await self.conn.execute(
                _DEFER, {"job_id": job_id, "owner": owner, "delay_s": delay_s, "error": error}
            )
        ).first()
        if matched is None:
            return False
        await self.conn.execute(_CLOSE_FAILED_RUN_BATCHES, {"job_id": job_id})
        return True

    async def release(self, job_id: int, owner: str) -> None:
        """Give back a claimed job that never ran: queued again, nothing counted."""
        await self.conn.execute(_RELEASE, {"job_id": job_id, "owner": owner})

    async def release_after_cancel(self, job_id: int, owner: str) -> bool:
        """Shutdown release of a cancelled run, in ONE transaction: release the job (owner-fenced,
        costs no attempt) and, only if that matched, close every still-'running' load batch linked
        to it as 'stopped' ('worker shutdown'). The runner closes its own batch while unwinding, but
        that close can fail or be cut short (or the cancel can land during a backfill chunk roll),
        and a released job must never leave a batch 'running' forever. Returns whether the release
        matched (False: we no longer own the job; nothing is touched)."""
        released = (
            await self.conn.execute(_RELEASE_RETURNING, {"job_id": job_id, "owner": owner})
        ).first()
        if released is None:
            return False
        await self.conn.execute(_CLOSE_CANCELLED_BATCHES, {"job_id": job_id})
        return True

    async def fail(self, job_id: int, owner: str, error: str | None) -> bool:
        """End a job this worker owns as 'failed' (costs an attempt). A pending pause / cancel
        request is logged as 'dropped'; ``finished_at`` is the database clock. Only when that matched,
        and in the same transaction, every load batch of the job still 'running' is closed 'failed'
        (see ``requeue``). Returns whether the owner fence matched."""
        matched = (
            await self.conn.execute(_FAIL, {"job_id": job_id, "owner": owner, "error": error})
        ).first()
        if matched is None:
            return False
        await self.conn.execute(_CLOSE_FAILED_RUN_BATCHES, {"job_id": job_id})
        return True

    # ---- control -----------------------------------------------------------------------------

    async def get(self, job_id: int) -> JobRow | None:
        row = (await self.conn.execute(_GET, {"job_id": job_id})).mappings().first()
        return JobRow.from_mapping(row) if row else None

    async def control(
        self,
        job_id: int,
        action: ControlAction,
        actor: str,
        *,
        record_busy: bool = True,
    ) -> ControlResult:
        """Apply a pause / resume / cancel and log it (one ``ingest_job_control`` row per call, same
        transaction): applied, requested, noop or refused (with the error code, which covers the
        parity pause refusal). A refusal is returned in ``error``, not raised, so that its row
        commits.

        A job whose row a worker's page transaction holds is refused as ``JobBusyError`` (409
        ``job_busy``). ``record_busy=False`` skips that refusal's log row, for a caller that will
        try again (``service.control_job`` writes it on its last try only)."""
        # A running job's page / unit transaction holds FOR NO KEY UPDATE on its row (the gate): do
        # not queue behind it.
        await self.conn.execute(_LOCK_TIMEOUT)
        try:
            # A savepoint: a lock timeout aborts the statement, and the refusal row must still be
            # writable afterwards.
            async with self.conn.begin_nested():
                row = (await self.conn.execute(_GET_LOCK, {"job_id": job_id})).mappings().first()
        except DBAPIError as exc:
            if _is_lock_timeout(exc):
                return await self._refuse(
                    job_id, action, actor, None, JobBusyError("job is busy; retry"), record_busy
                )
            raise
        if row is None:
            return ControlResult(None, "refused")
        job = JobRow.from_mapping(row)
        try:
            step = control_plan(action, job.status, job.control_request, job.kind)
        except InvalidJobStateError as exc:
            return await self._refuse(job_id, action, actor, job, exc)
        p = {"job_id": job_id, "actor": actor}
        sql: dict[str, str] = {
            "pause_queued": "UPDATE landing.ingest_job SET status = 'paused', "
            "control_request = NULL, control_requested_by = NULL "
            "WHERE job_id = :job_id AND status = 'queued'",
            "request_pause": "UPDATE landing.ingest_job SET control_request = 'pause', "
            "control_requested_by = :actor WHERE job_id = :job_id AND status = 'running'",
            "request_cancel": "UPDATE landing.ingest_job SET control_request = 'cancel', "
            "control_requested_by = :actor WHERE job_id = :job_id AND status = 'running'",
            "cancel_now": "UPDATE landing.ingest_job SET status = 'cancelled', "
            "finished_at = clock_timestamp(), control_request = NULL, control_requested_by = NULL "
            "WHERE job_id = :job_id AND status IN ('queued','paused')",
            "resume_paused": "UPDATE landing.ingest_job SET status = 'queued', not_before = now() "
            "WHERE job_id = :job_id AND status = 'paused'",
            "clear_pause_request": "UPDATE landing.ingest_job SET control_request = NULL, "
            "control_requested_by = NULL WHERE job_id = :job_id "
            "AND status IN ('queued','running') AND control_request IS NOT NULL",
        }
        if step == "request_cancel" and job.control_request == "pause":
            # The cancel replaces a pending pause that never took effect: log it as 'dropped'
            # (actor = whoever asked for the pause) before the 'requested' row for the cancel.
            await self.conn.execute(_DROP_PAUSE, {"job_id": job_id})
        if step != "noop":
            await self.conn.execute(text(sql[step]), p)
        outcome = _STEP_OUTCOME.get(step, "applied")
        await record_control(self.conn, job_id, action, outcome, actor)
        return ControlResult(await self.get(job_id), outcome)

    async def _refuse(
        self,
        job_id: int,
        action: ControlAction,
        actor: str,
        job: JobRow | None,
        error: IngestError,
        record: bool = True,
    ) -> ControlResult:
        """Log the refusal (in its own savepoint) and return it. A lock timeout on that INSERT is
        ``job_busy`` as well, and then there is no row: the savepoint is rolled back and the
        transaction stays usable."""
        if record:
            try:
                async with self.conn.begin_nested():
                    await record_control(
                        self.conn, job_id, action, "refused", actor, error_code=error.code
                    )
            except DBAPIError as exc:
                if not _is_lock_timeout(exc):
                    raise
                return ControlResult(job, "refused", JobBusyError("job is busy; retry"))
        return ControlResult(job or await self.get(job_id), "refused", error)


def _is_lock_timeout(exc: DBAPIError) -> bool:
    return getattr(exc.orig, "sqlstate", None) == "55P03"  # lock_not_available
