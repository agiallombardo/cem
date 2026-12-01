"""Worker: claims a bundle of due jobs (the anchor: the highest-priority due job's source system) and runs them.

* Claiming is ``UPDATE ... FOR UPDATE SKIP LOCKED`` with a lease; a heartbeat renews it and an
  expired lease is reclaimed (crash recovery). No advisory locks (transaction-mode pooler).
* A NEW bundle starts as the jobs of one source system (the claim SQL's anchor, priority order,
  ``ingest_bundle_max``), run concurrently through ONE shared rate limit and concurrency cap
  (``SessionPool``, per process); loaders with the same ``bundle_key`` share one HTTP client.
* Refill: whenever the bundle has free places (and the worker is not stopping) they are offered
  through the same global, priority-ordered claim a new bundle uses (any source system, same
  filters), after a reclaim. It runs when a job ends AND every ``ingest_poll_s`` while places are
  free, so one long job (a multi-day backfill, a full_compare sweep) neither leaves the slot's other
  places idle nor keeps higher-priority or later-due jobs of other systems waiting, and crashed
  workers' jobs are reclaimed while a slot has a free place in a long bundle (a slot whose every
  place is taken reclaims when one ends). The refill is skipped while the heartbeat is failing (no
  successful renewal for two heartbeat intervals): a claim proves the database reachable, not that
  leases can be renewed. Both the reclaim and the claim leave the bundle's LIVE job ids alone, not
  every row of the slot's lease owner: a job whose lease lapsed mid-fetch is still running in this
  process and is left to the heartbeat fence (its next beat renews or cancels it), never reclaimed
  or claimed straight back as a second concurrent run, while a row the slot abandoned (a crashed
  job, a lost job, a failed release) is reclaimed by the next refill once its lease has expired; and ``run_bundle`` still never
  spawns a job id that already has a live task (such a claim, which the exclusion makes
  unexpected, is released, no attempt). The places never exceed
  ``ingest_bundle_max``, which is what ``check_pool_size`` sized the connections for, and each
  source's rate and concurrency limits stay in the shared ``SessionPool``. The bundle ends when
  nothing is claimable and nothing runs. A claim (new bundle, refill) and the hand-back of a
  duplicate claim are bounded to half a lease: a hung one is a failed one (a heartbeat is at most a
  third of a lease, so what the claim took still gets a renewal); if it had committed, its rows
  wait for their lease and cost an attempt, like any lost acknowledgement. A refill that keeps
  failing is ERROR (traceback) at first, WARNING for repeats, ERROR again every ``REFILL_ALERT_S``
  (while heartbeats work: with failing ones the refill is suspended, ``refill_suspended``).
* A failed run is retried with exponential backoff + jitter (``not_before``) until ``max_attempts``
  failed attempts. An attempt is counted when a run ends in error or a lease is reclaimed (a crash);
  claiming, pause/resume, shutdown release, a switched-off feed and a deferral (a shadow run whose
  partition lock timed out behind a purge: requeued with a delay that grows with the job's
  consecutive deferrals, counted in this worker; a failed write of the deferral is tried once more,
  safe because it is owner-fenced) cost nothing. Deferrals are logged at ERROR once the delays
  the worker imposed add up to more than ``DEFER_ALERT_S`` (a pause or a wait for a place between
  deferrals does not count). All lease and
  backoff times use the database clock (seconds are passed, never worker timestamps).
* Lease ownership: every worker write to a running job (heartbeat, requeue, fail; the runner's
  ``end_job``) is ``WHERE lease_owner = :me``. The runner's per-unit gate re-reads ownership and
  stops with ``lost``, and renews the lease itself at the end of each unit when it is due, so a unit
  that is busy holds its own lease. The heartbeat renews idle jobs; a row it skips because our own
  unit has it locked counts as still ours (the gate fences that unit), and only a job whose owner
  changed or that left 'running' is reported lost and cancelled. Each job carries the time its lease
  was last PROVEN (set when it was claimed, moved on every successful renewal and when one of its
  units COMMITTED after renewing the lease, reported through ``store.LEASE_RENEWED``; a unit that
  commits without renewing proves nothing; dropped when the job ends): when heartbeats fail,
  only a job not proven for a full lease is fenced (its lease is gone anyway), so a job claimed
  seconds ago with a fresh lease is never cancelled for older failures and costs no attempt. A
  lost job stays out of the renewed set, but one still not done a lease (``ingest_lease_s``) after
  it was fenced is cancelled again, and again every further lease (its close hung); with every job
  lost the beat is still an empty round trip to the database, so ``last_ok`` moves only when the
  database answered. A hung renewal is cut off after one heartbeat interval plus up to about 10 s of
  psycopg cancel/drain on a dead connection.
* Shutdown: when ``stop`` is set, no new bundle is claimed, claimed-but-unstarted jobs are
  requeued, and running jobs get ``ingest_shutdown_grace_s`` to finish before being cancelled; one
  still not done a lease later (its close hung) is cancelled again, and again every lease
  (``shutdown_job_recancelled``; a job fenced as lost is left to the heartbeat, also by the grace
  pass, while the heartbeat is alive), also when the bundle itself is cancelled (a second cancel is
  forwarded to the jobs and to the heartbeat), so no job holds the process for ever. A close
  shorter than a lease is not interrupted by the guard (the heartbeat's fence and a cancel of the
  bundle can still cut it). Worst case after ``stop``: the grace + one lease for each cancel a close
  swallows (+ the lost-job re-cancels on the heartbeat's clock, and up to half a lease per duplicate
  hand-back of a refill) + half a lease (the release), plus the driver's drain; a hung claim adds
  up to half a lease. ``run`` waits for every slot to end (cancelling the others when one fails)
  before the pool is closed. A
  cancelled job's open page rolls back (the checkpoint is the last committed page) and the runner
  closes its load batch while unwinding; the worker then releases the job (owner-fenced, no attempt)
  and, in the same transaction, closes any load batch of the job still 'running' ('stopped', 'worker
  shutdown': the runner's own close can fail or be cut short), so it is claimable at once. The
  release is bounded to half a lease and always awaited to its end (a re-cancel never abandons it);
  if it fails (``job_release_failed``), the lease expires and the next claim reclaims it.
"""

from __future__ import annotations

import asyncio
import functools
import itertools
import logging
import math
import os
import secrets
import socket
import time
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import ClassVar, Protocol

import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.config import Settings
from cem.db.transaction import transaction
from cem.ingestion.cancelling import cancel_and_wait
from cem.ingestion.errors import FeedDisabledError, FeedNotRegisteredError, InvalidJobRequestError
from cem.ingestion.jobs import JobStore
from cem.ingestion.parity_store import run_parity
from cem.ingestion.registry import UnknownLoaderError, get_loader
from cem.ingestion.runner import RunResult, _is_retryable, describe_error, run_job
from cem.ingestion.scheduling import _RNG, backoff_delay, decide_retry
from cem.ingestion.session import SessionPool
from cem.ingestion.store import LEASE_RENEWED, JobRow, UnitOfWork, sql_unit_of_work
from cem.logging import error_fields

log = structlog.get_logger(__name__)

#: Stable ``error_code`` values of the worker's own failure events.
ERR_RUN_FAILED = "run_failed"
ERR_RUN_DEFERRED = "run_deferred"
ERR_JOB_CRASHED = "job_crashed"
ERR_SETUP_FAILED = "job_setup_failed"
ERR_CLAIM_FAILED = "claim_failed"
ERR_HEARTBEAT_FAILED = "heartbeat_failed"
ERR_LEASE_EXPIRED = "lease_expired_unrenewed"
ERR_LEASE_NOT_RENEWED = "lease_not_renewed"

#: A job whose deferrals add up to more than this (the delays the worker imposed) is logged at ERROR
#: (something holds its partition).
DEFER_ALERT_S = 3600.0
#: A refill claim that keeps failing is logged at ERROR (with a traceback) again after this long.
REFILL_ALERT_S = 900.0
#: A ``Retry-After`` wait is stretched by up to this fraction, at random.
RETRY_AFTER_JITTER = 0.25
#: Deferrals beyond this many only repeat the capped delay (keeps ``2 ** n`` small).
MAX_DEFER_STEP = 20


def _raise_if_cancelling() -> None:
    """Call in an ``except Exception``: when the running task is being cancelled, the exception is
    a cancel that surfaced as an error (a driver failing while it drains): leave, do not go on. A
    mere ``asyncio.timeout`` does not count (it uncancels the task before its error arrives)."""
    task = asyncio.current_task()
    if task is not None and task.cancelling():
        raise asyncio.CancelledError


class _SetupError(Exception):
    """The loader or its source session could not be built (the cause is chained)."""


@dataclass(slots=True)
class _BeatHealth:
    """When the bundle's heartbeat last succeeded (the start of the renewal that did; the bundle's
    start before the first one). The refill is skipped while this is more than two heartbeat
    intervals old. Not a fence: that is per job, by the time each lease was last proven."""

    last_ok: float


@dataclass(slots=True)
class _Deferral:
    """A job's run of consecutive deferrals in this worker: how many, the seconds the worker itself
    imposed so far (the delays that have run out; never a pause or a wait for a place), the clock()
    of the last one and the delay it imposed."""

    count: int
    deferred_s: float
    last: float
    delay: float


@dataclass(slots=True)
class _RefillState:
    """Per bundle: whether the last refill claim failed (repeats are logged at WARNING, no traceback,
    until one succeeds, except one ERROR with a traceback each ``REFILL_ALERT_S``; ``failed_since``
    and ``alerted_at`` are the clock() of the first failure and of the last ERROR), and whether the
    refill is suspended because the heartbeat is failing (one ``refill_suspended`` event per
    episode)."""

    failing: bool = False
    failed_since: float = 0.0
    alerted_at: float = 0.0
    suspended: bool = False  # the refill is being skipped for lack of lease proof (logged once)


@dataclass(slots=True)
class _JobOutcome:
    """What happened to one job in this worker: filled while it runs, emitted once as
    ``job_completed`` (the job's wide event). Never a lease-expiry guess: only what we observed."""

    outcome: str = (
        "failed"  # succeeded | failed | retry | deferred | paused | cancelled | lost | released
    )
    error_code: str | None = None
    load_batch_id: int | None = None


def new_worker_id() -> str:
    """Stable for the life of the process, unique across processes and hosts."""
    return f"{socket.gethostname()}:{os.getpid()}:{secrets.token_hex(4)}"


class JobsPort(Protocol):
    """The slice of ``JobStore`` the worker uses (a seam for tests)."""

    async def reclaim_expired(
        self, live_owner: str | None = None, live_ids: Sequence[int] = ()
    ) -> list[int]: ...
    async def claim(
        self, owner: str, lease_s: float, limit: int, exclude_ids: Sequence[int] = ()
    ) -> list[JobRow]: ...
    async def heartbeat(self, owner: str, job_ids: Sequence[int], lease_s: float) -> set[int]: ...
    async def requeue(self, job_id: int, owner: str, delay_s: float, error: str | None) -> bool: ...
    async def defer(self, job_id: int, owner: str, delay_s: float, error: str | None) -> bool: ...
    async def fail(self, job_id: int, owner: str, error: str | None) -> bool: ...
    async def release_after_cancel(self, job_id: int, owner: str) -> bool: ...
    async def release(self, job_id: int, owner: str) -> None: ...


JobsFactory = Callable[[str], AbstractAsyncContextManager[JobsPort]]


class Worker:
    def __init__(
        self,
        engine: AsyncEngine,
        settings: Settings,
        pool: SessionPool,
        unit_of_work: UnitOfWork | None = None,
        *,
        worker_id: str | None = None,
        jobs: JobsFactory | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """``unit_of_work`` defaults to :func:`sql_unit_of_work`. A custom one must end every unit
        through ``renew_gated_lease`` the way ``sql_unit_of_work`` does: the runner's per-unit gate
        takes the job row without renewing the lease, and the lease is renewed only as the unit
        commits, so a unit of work that skips it lets a long unit's lease lapse. After a commit that
        renewed, it should call the ``LEASE_RENEWED`` observer (see ``sql_unit_of_work``): that is
        proof of the lease for the heartbeat's fence, one that does not call it just gives none."""
        self.engine = engine
        self.settings = settings
        self.pool = pool
        self.uow = unit_of_work or sql_unit_of_work(engine)
        self.worker_id = worker_id or new_worker_id()
        self._jobs = jobs or self._sql_jobs
        self._clock = clock
        # (job_id, generation) of the runs cancelled because their lease could not be renewed. Keyed
        # by generation so a run that is still unwinding never taints a later claim of the same id.
        self._lost: set[tuple[int, int]] = set()
        # (job_id, generation) -> clock() of its last cancel for a lost lease (re-cancelled a lease
        # later while it is still not done).
        self._lost_at: dict[tuple[int, int], float] = {}
        # One counter for the whole worker: ``_lost`` is shared by every slot's bundle.
        self._generations = itertools.count(1)
        # job_id -> its consecutive deferrals: the delay grows with the count. Per worker process,
        # kept here, not in the row (JobRow carries no params / last_error); a restart resets it. An
        # entry not touched for DEFER_ALERT_S + ingest_retry_max_s is dropped when the next deferral
        # is recorded (the job ran or is gone).
        self._deferrals: dict[int, _Deferral] = {}

    @asynccontextmanager
    async def _sql_jobs(self, owner: str) -> AsyncIterator[JobsPort]:
        async with transaction(self.engine, f"worker:{owner}") as conn:
            yield JobStore(conn)

    def owner_for(self, slot: int) -> str:
        """The ``lease_owner`` of one slot: unique per process and slot."""
        return f"{self.worker_id}:{slot}"

    async def claim_bundle(self, owner: str) -> list[JobRow]:
        """Reclaim, then claim a new bundle. Bounded to half a lease (a heartbeat is at most a third,
        so what the claim took still gets one renewal before it lapses): a hung claim is a failed
        one. If it had committed, its rows wait for their lease and cost an attempt, like any lost
        acknowledgement."""
        async with asyncio.timeout(self.settings.ingest_lease_s / 2), self._jobs(owner) as store:
            await store.reclaim_expired()
            return await store.claim(
                owner, self.settings.ingest_lease_s, self.settings.ingest_bundle_max
            )

    async def _heartbeat(
        self,
        owner: str,
        active: dict[int, int],
        tasks: dict[int, asyncio.Task[None]],
        health: _BeatHealth | None = None,
        proven: dict[int, float] | None = None,
    ) -> None:
        """Renew the lease every ``ingest_heartbeat_s`` (settings keep it <= lease / 3).

        ``active`` maps each running job to the generation of its claim: a job id can be claimed
        again (a refill) while a renewal for its previous run is in flight, and only a job whose
        sampled generation still matches is treated as lost. A job the renewal does not return
        (reclaimed, or no longer ours) is cancelled so it cannot write another page. ``proven`` maps
        each job to the clock() time its lease was last proven (claimed, or renewed): when the
        renewal fails, only a job not proven for a whole lease is cancelled (its lease has expired
        and another worker may already own it); a job claimed since keeps running.
        """
        s = self.settings
        health = health or _BeatHealth(self._clock())
        proven = proven if proven is not None else {}
        born = self._clock()
        while True:
            await asyncio.sleep(s.ingest_heartbeat_s)
            # A job already fenced as lost is left out of the renewal: it is unwinding, and renewing
            # its dead lease would be wrong. It is not left alone for ever: one still not done a
            # lease after it was fenced (its close hung) is cancelled again, and again every
            # further lease, whether or not the renewal below works. ``active`` itself keeps it, so
            # the refill still excludes its id.
            sampled = {i: g for i, g in active.items() if (i, g) not in self._lost}
            ids = sorted(sampled)
            started = self._clock()  # the lease is renewed after this: a safe lower bound
            for job_id, gen in list(active.items()):
                at = self._lost_at.get((job_id, gen))
                if (
                    (job_id, gen) in self._lost
                    and at is not None
                    and started - at >= s.ingest_lease_s
                ):
                    self._lost_at[(job_id, gen)] = started
                    log.warning(
                        "lost_job_recancelled",
                        worker=self.worker_id,
                        lease_owner=owner,
                        job_id=job_id,
                    )
                    self._cancel(tasks, job_id)
            if not active:
                health.last_ok = started  # an empty bundle is healthy; there is nothing to renew
                continue
            try:
                # Bounded to one interval (plus up to about 10 s of psycopg cancel/drain on a dead
                # connection): a hung renewal is a failed one (the except below), never proof, and
                # must not stall this loop (it would suspend the refill and the fence). With every
                # job lost ``ids`` is empty and this is still a real round trip, so ``last_ok``
                # only moves when the database answered.
                async with asyncio.timeout(s.ingest_heartbeat_s), self._jobs(owner) as store:
                    alive = await store.heartbeat(owner, ids, s.ingest_lease_s)
            except Exception as exc:
                log.warning(
                    "heartbeat_failed",
                    worker=self.worker_id,
                    lease_owner=owner,
                    **error_fields(exc, error_code=ERR_HEARTBEAT_FAILED),
                    exc_info=exc,
                )
                _raise_if_cancelling()  # the bundle ended: never loop on, whatever the cancel became
                stale = [
                    i
                    for i in ids
                    if self._clock() - proven.get(i, born) >= s.ingest_lease_s
                    and active.get(i) == sampled[i]
                ]
                if stale:
                    log.error(
                        "lease_expired_unrenewed",
                        worker=self.worker_id,
                        lease_owner=owner,
                        job_ids=stale,
                        error_code=ERR_LEASE_EXPIRED,
                    )
                    for job_id in stale:
                        self._cancel_lost(tasks, job_id, sampled[job_id])
                continue
            health.last_ok = started
            for i in alive:
                if active.get(i) == sampled[i]:
                    proven[i] = max(proven.get(i, started), started)  # never moved back
            # Only a job still running after the await AND still the same claim: one that ended (or
            # was released, even re-claimed by a refill) meanwhile is not lost, and must not poison
            # ``_lost`` for a later run with the same id.
            for lost in set(ids) - alive:
                if active.get(lost) == sampled[lost]:
                    log.warning("lease_not_renewed", job_id=lost, error_code=ERR_LEASE_NOT_RENEWED)
                    self._cancel_lost(tasks, lost, sampled[lost])

    def _cancel_lost(
        self, tasks: dict[int, asyncio.Task[None]], job_id: int, generation: int
    ) -> None:
        """Cancel a job whose lease is gone; ``_run_one`` reports it as ``lost``, not ``cancelled``."""
        self._lost.add((job_id, generation))
        self._lost_at[(job_id, generation)] = self._clock()
        self._cancel(tasks, job_id)

    @staticmethod
    def _cancel(tasks: dict[int, asyncio.Task[None]], job_id: int) -> None:
        task = tasks.get(job_id)
        if task is not None and not task.done():
            task.cancel()

    async def _stop_after_grace(
        self,
        stop: asyncio.Event,
        tasks: dict[int, asyncio.Task[None]],
        active: dict[int, int] | None = None,
        owner: str = "",
        beat: asyncio.Future[None] | None = None,
    ) -> None:
        """After the grace cancel every job not fenced as lost; then, until this task is cancelled
        (the bundle ended), cancel again each job still not done a lease later (its close hung).
        A job fenced as lost is left to the heartbeat (``beat``) while that is alive: it re-cancels
        those on its own clock. A close shorter than a lease is not interrupted by this guard."""
        await stop.wait()
        await asyncio.sleep(self.settings.ingest_shutdown_grace_s)
        active = active if active is not None else {}
        for job_id in list(tasks):
            if not self._left_to_beat(job_id, active, beat):
                self._cancel(tasks, job_id)
        while True:
            await asyncio.sleep(self.settings.ingest_lease_s)
            for job_id, task in list(tasks.items()):
                if task.done() or self._left_to_beat(job_id, active, beat):
                    continue
                self._warn_recancelled(owner, job_id)
                task.cancel()

    def _left_to_beat(
        self, job_id: int, active: dict[int, int], beat: asyncio.Future[None] | None
    ) -> bool:
        """A job fenced as lost is left to the heartbeat, while that is alive to do it."""
        return (job_id, active.get(job_id)) in self._lost and (beat is None or not beat.done())

    def _warn_recancelled(self, owner: str, job_id: int) -> None:
        log.warning(
            "shutdown_job_recancelled",
            worker=self.worker_id,
            lease_owner=owner,
            job_id=job_id,
        )

    async def _refill(
        self, owner: str, free: int, live_ids: Sequence[int], state: _RefillState | None = None
    ) -> list[JobRow]:
        """Claim up to ``free`` more due jobs for the places a finished job left, through the same
        global, priority-ordered claim a new bundle uses, after ``reclaim_expired()`` (crashed
        workers' jobs, and rows this slot abandoned, are recovered while it sits in a long bundle).
        ``live_ids`` are the jobs this bundle is still running: the reclaim leaves this slot's rows
        for exactly those ids alone (a lapsed lease of a job still running here is the heartbeat
        fence's business) and the claim never returns them, so a live job is never taken back as a
        second run. A database blip is logged and means no refill now: the next job end or poll tick
        tries again (repeats of a failure are WARNING, without a traceback, until one succeeds). The
        claim is bounded to half a lease like ``claim_bundle``: a hung one is a failed one."""
        try:
            async with (
                asyncio.timeout(self.settings.ingest_lease_s / 2),
                self._jobs(owner) as store,
            ):
                await store.reclaim_expired(live_owner=owner, live_ids=live_ids)
                jobs = await store.claim(
                    owner, self.settings.ingest_lease_s, free, exclude_ids=live_ids
                )
        except Exception as exc:
            _raise_if_cancelling()
            now = self._clock()
            repeat = state is not None and state.failing
            if state is not None and not repeat:
                state.failing, state.failed_since, state.alerted_at = True, now, now
            fields: dict[str, object] = {}
            if repeat and state is not None:
                fields = {"repeat": True, "failing_for_s": round(now - state.failed_since)}
            alert = repeat and state is not None and now - state.alerted_at >= REFILL_ALERT_S
            if alert and state is not None:
                state.alerted_at = now
            if repeat and not alert:
                log.warning(
                    "claim_failed",
                    worker=self.worker_id,
                    lease_owner=owner,
                    refill=True,
                    **fields,
                    **error_fields(exc, error_code=ERR_CLAIM_FAILED),
                )
            else:
                log.error(
                    "claim_failed",
                    worker=self.worker_id,
                    lease_owner=owner,
                    refill=True,
                    **fields,
                    **error_fields(exc, error_code=ERR_CLAIM_FAILED),
                    exc_info=exc,
                )
            return []
        if state is not None:
            state.failing = False
        return jobs

    async def run_bundle(
        self,
        owner: str,
        jobs: list[JobRow],
        stop: asyncio.Event | None = None,
        claimed_at: float | None = None,
    ) -> None:
        """Run the claimed jobs concurrently; as one ends, refill its place with more due jobs (see
        the module docstring). One job's failure never touches its siblings. Returns when no job is
        left running and none is claimable. ``claimed_at`` is the clock() taken before the claim
        (the leases start after it): the first proof time of the jobs (default: now)."""
        active = {
            j.job_id: next(self._generations) for j in jobs
        }  # job id -> generation of its claim
        tasks: dict[int, asyncio.Task[None]] = {}
        running: set[asyncio.Task[None]] = set()
        health = _BeatHealth(self._clock())
        # when each live job's lease was last proven; dropped when the job ends
        proven = {j.job_id: health.last_ok if claimed_at is None else claimed_at for j in jobs}
        refill_state = _RefillState()
        beat = asyncio.create_task(self._heartbeat(owner, active, tasks, health, proven))
        guard = (
            asyncio.create_task(self._stop_after_grace(stop, tasks, active, owner, beat))
            if stop
            else None
        )
        log.info(
            "bundle_claimed",
            worker=self.worker_id,
            lease_owner=owner,
            job_ids=sorted(active),
            source_system=jobs[0].source_system,
        )

        def spawn(j: JobRow) -> None:
            task = asyncio.create_task(
                self._run_one(owner, j, active, stop, active[j.job_id], proven)
            )
            tasks[j.job_id] = task
            running.add(task)
            task.add_done_callback(functools.partial(_forget, j.job_id))

        def _forget(job_id: int, task: asyncio.Task[None]) -> None:
            if tasks.get(job_id) is task:  # a refill may already have re-used the id
                del tasks[job_id]
                proven.pop(job_id, None)

        try:
            for j in jobs:
                spawn(j)
            while running:
                # Free places are offered when a job ends AND on every poll tick, so one long job
                # does not keep them idle (nor keep this slot from reclaiming) until it ends.
                waiting = self.settings.ingest_bundle_max > len(running) and not (
                    stop is not None and stop.is_set()
                )
                finished, _ = await asyncio.wait(
                    running,
                    timeout=self.settings.ingest_poll_s if waiting else None,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                running -= finished
                for task in finished:
                    if not task.cancelled():
                        task.exception()  # retrieved: _run_one already logged it
                free = self.settings.ingest_bundle_max - len(running)
                if free <= 0 or (stop is not None and stop.is_set()):
                    continue
                if self._clock() - health.last_ok > 2 * self.settings.ingest_heartbeat_s:
                    if not refill_state.suspended:
                        refill_state.suspended = True
                        log.warning(
                            "refill_suspended",
                            worker=self.worker_id,
                            lease_owner=owner,
                            since_last_renewal_s=round(self._clock() - health.last_ok, 1),
                        )
                    continue  # heartbeats are failing: a claim now could not be kept alive
                refill_state.suspended = False
                claimed_at = self._clock()  # the new leases start after this
                live_ids = sorted(set(active) | {i for i, t in tasks.items() if not t.done()})
                more = []
                duplicates = []
                for j in await self._refill(owner, free, live_ids, refill_state):
                    live = tasks.get(j.job_id)
                    if j.job_id in active or (live is not None and not live.done()):
                        duplicates.append(j)
                    else:
                        more.append(j)
                if more:
                    # Registered before any of them runs, so the heartbeat renews them at once. Each
                    # carries its own proof time (the claim), so an older heartbeat failure never
                    # fences a fresh claim; ``health.last_ok`` is not touched.
                    for j in more:
                        active[j.job_id] = next(self._generations)
                        proven[j.job_id] = claimed_at
                    log.info(
                        "bundle_refilled",
                        worker=self.worker_id,
                        lease_owner=owner,
                        job_ids=sorted(j.job_id for j in more),
                        source_system=more[0].source_system,
                    )
                    for j in more:
                        spawn(j)
                # Never two runs of one job: hand a duplicate claim back (no attempt), after the
                # fresh ones run (the hand-back may take up to half a lease).
                for j in duplicates:
                    await self._release_duplicate(owner, j)
        finally:
            await self._wind_down(owner, running, tasks, active, beat, guard)

    async def _wind_down(
        self,
        owner: str,
        running: set[asyncio.Task[None]],
        tasks: dict[int, asyncio.Task[None]],
        active: dict[int, int],
        beat: asyncio.Task[None],
        guard: asyncio.Task[None] | None,
    ) -> None:
        """The bundle ends (or was cancelled): cancel its jobs, and again each lease while one is
        still running (its close hung), so the bundle cannot outlive them for ever, then stop the
        heartbeat and the shutdown guard. A cancel of the bundle itself landing meanwhile is
        remembered, forwarded to the jobs again, and re-raised at the end: it never abandons a
        running job. A job fenced as lost is left to the heartbeat while it is alive."""
        if guard is not None:
            guard.cancel()  # its timers must not run next to this loop's
        outer = False
        loop = asyncio.get_running_loop()
        lease = self.settings.ingest_lease_s
        quiet_since = loop.time()  # the first cancel pass, then the last warned pass

        def cancel_pending(pending: set[asyncio.Task[None]], warn: bool) -> None:
            names = {t: i for i, t in tasks.items()}
            for task in pending:
                if task.done():
                    continue  # kept in ``pending`` so the next wait retrieves it; not cancelled
                job_id = names.get(task, 0)
                if self._left_to_beat(job_id, active, beat):
                    continue
                if warn:
                    self._warn_recancelled(owner, job_id)
                task.cancel()

        try:
            pending = set(running)
            cancel_pending(pending, warn=False)
            while pending:
                try:
                    done, pending = await asyncio.wait(pending, timeout=lease)
                except asyncio.CancelledError:
                    outer = True
                    # Forwarded at once, warned like any pass. _run_slots re-cancels on the same
                    # period a moment earlier than this timer: half a lease of tolerance is for that.
                    warn = loop.time() - quiet_since >= lease / 2
                    if warn:
                        quiet_since = loop.time()
                    cancel_pending(pending, warn=warn)
                    continue
                for task in done:
                    if not task.cancelled():
                        task.exception()  # retrieved: _run_one already logged it
                quiet_since = loop.time()
                cancel_pending(pending, warn=True)
        finally:
            helpers = {"heartbeat": beat, "shutdown_guard": guard}
            try:
                # A cancel the heartbeat swallowed or turned into an error is cancelled again each
                # lease; an outer cancel landing here is forwarded the same way and re-raised.
                await cancel_and_wait(
                    [t for t in helpers.values() if t is not None], self.settings.ingest_lease_s
                )
            finally:
                for name, helper in helpers.items():
                    if helper is not None and helper.done() and not helper.cancelled():
                        exc = helper.exception()
                        if isinstance(exc, Exception):  # a helper that crashed: it is not silent
                            log.error(
                                "bundle_helper_crashed",
                                worker=self.worker_id,
                                lease_owner=owner,
                                helper=name,
                                **error_fields(exc, error_code="bundle_helper_crashed"),
                                exc_info=exc,
                            )
        if outer:
            raise asyncio.CancelledError

    async def _release_duplicate(self, owner: str, job: JobRow) -> None:
        """A claim returned a job id this bundle is still running (the claim excludes live ids, so
        this is a guard that caught it, not an invariant breach): give it back (owner-fenced, no
        attempt); the run in progress is then stopped by its gate or the heartbeat as lost. If the
        release fails the lease expires and the job is reclaimed."""
        log.warning(
            "job_claimed_twice",
            worker=self.worker_id,
            lease_owner=owner,
            job_id=job.job_id,
            error_code="job_claimed_twice",
            note="caught by the spawn guard; handed back, no attempt",
        )
        try:
            async with (
                asyncio.timeout(self.settings.ingest_lease_s / 2),
                self._jobs(owner) as store,
            ):
                await store.release(job.job_id, owner)
        except Exception as exc:
            _raise_if_cancelling()
            log.error(
                "job_release_failed",
                reason="claimed_twice",
                job_id=job.job_id,
                **error_fields(exc, error_code="job_release_failed"),
                exc_info=exc,
            )

    async def _run_one(
        self,
        owner: str,
        job: JobRow,
        active: dict[int, int],
        stop: asyncio.Event | None = None,
        generation: int = 0,
        proven: dict[int, float] | None = None,
    ) -> None:
        """One job = one boundary: per-job context bound for every event inside this task, and
        exactly one ``job_completed`` in ``finally`` (whatever happens, including cancellation).
        A unit of this job that commits after renewing the lease is proof of it (``proven``)."""
        out = _JobOutcome()
        started = time.monotonic()

        def lease_renewed(age: float) -> None:
            if proven is not None and active.get(job.job_id) == generation:  # our own claim
                proven[job.job_id] = max(proven.get(job.job_id, -math.inf), self._clock() - age)

        token = LEASE_RENEWED.set(lease_renewed)
        with structlog.contextvars.bound_contextvars(
            job_id=job.job_id,
            kind=job.kind,
            source_system=job.source_system,
            entity=job.entity,
            worker=self.worker_id,
            lease_owner=owner,
            attempt=job.attempts + 1,  # this run; claiming costs nothing
        ):
            try:
                if stop is not None and stop.is_set():
                    await self._release(owner, job, "shutdown", out)
                    return
                log.info("job_started", max_attempts=job.max_attempts)
                await self._handle(owner, job, out)
            except asyncio.CancelledError:
                # Cancelled by the shutdown grace, or by the heartbeat (lease gone): expected, not an error.
                lost = (job.job_id, generation) in self._lost
                out.outcome = "lost" if lost else "cancelled"
                out.error_code = None
                if not lost:
                    # The shutdown grace expired: the runner has closed the batch while unwinding,
                    # so hand the job back now (owner-fenced, no attempt) rather than leave it to
                    # a lease expiry and a reclaim that would cost one.
                    await self._release_after_cancel(owner, job)
                raise
            except (
                Exception
            ) as exc:  # the recording itself failed: the lease will expire and reclaim
                out.outcome, out.error_code = "failed", ERR_JOB_CRASHED
                log.error(
                    "job_crashed", **error_fields(exc, error_code=ERR_JOB_CRASHED), exc_info=exc
                )
            finally:
                LEASE_RENEWED.reset(token)
                self._lost.discard((job.job_id, generation))
                self._lost_at.pop((job.job_id, generation), None)
                if out.outcome != "deferred":
                    self._deferrals.pop(job.job_id, None)
                if active.get(job.job_id, generation) == generation:
                    # only our own claim: a refill may already have claimed the id again
                    active.pop(job.job_id, None)
                self._log_completed(out, started)

    # ``outcome`` uses the logging standard's shared enum (see cem.logging), the same values
    # request and audit events use; ``result`` keeps the job-specific detail.
    _SHARED_OUTCOME: ClassVar[Mapping[str, str]] = {
        "succeeded": "success",
        "failed": "failure",
        "retry": "failure",
        "deferred": "cancelled",  # the run did not start: nothing failed, no attempt counted
        "lost": "failure",
        "paused": "cancelled",
        "cancelled": "cancelled",
        "released": "cancelled",
    }

    @classmethod
    def _log_completed(cls, out: _JobOutcome, started: float) -> None:
        level = {
            "failed": logging.ERROR,
            "retry": logging.WARNING,
            "deferred": logging.WARNING,
            "lost": logging.WARNING,
        }
        with suppress(Exception):  # logging never masks the job's own exception
            log.log(
                level.get(out.outcome, logging.INFO),
                "job_completed",
                outcome=cls._SHARED_OUTCOME.get(out.outcome, "failure"),
                result=out.outcome,
                duration_ms=round((time.monotonic() - started) * 1000),
                error_code=out.error_code,
                load_batch_id=out.load_batch_id,
            )

    async def _handle(self, owner: str, job: JobRow, out: _JobOutcome) -> None:
        try:
            result = await self._execute(job)
        except (FeedNotRegisteredError, UnknownLoaderError, InvalidJobRequestError) as exc:
            # Not retryable: nothing about the job changes between attempts.
            code = getattr(exc, "code", None) or "unknown_loader"
            if await self._fail(owner, job, describe_error(exc), out):
                out.outcome, out.error_code = "failed", code
                log.warning("job_failed", error_code=code, outcome="failure")
        except _SetupError as setup:
            cause = setup.__cause__ or setup
            log.error(
                "job_setup_failed",
                **error_fields(cause, error_code=ERR_SETUP_FAILED),
                exc_info=cause,
            )
            error = describe_error(cause)
            if _is_retryable(cause):
                await self._retry_or_fail(owner, job, error, out, error_code=ERR_SETUP_FAILED)
            elif await self._fail(owner, job, error, out):
                out.outcome, out.error_code = "failed", ERR_SETUP_FAILED
                log.warning("job_failed", error_code=ERR_SETUP_FAILED, outcome="failure")
        except FeedDisabledError:
            # switched off after the claim: wait queued, no cost
            await self._release(owner, job, "feed_disabled", out)
        else:
            out.load_batch_id = result.load_batch_id
            if result.status == "failed" and result.retryable and result.deferred:
                await self._defer(owner, job, result.error, out)
            elif result.status == "failed" and result.retryable:
                await self._retry_or_fail(owner, job, result.error, out, result.retry_after_s)
            elif result.status == "failed":  # not retryable: the runner already ended the job
                out.outcome, out.error_code = "failed", ERR_RUN_FAILED
                log.warning("job_failed", error_code=ERR_RUN_FAILED, outcome="failure")
            else:
                # succeeded / paused / cancelled / lost were recorded by the runner (a lost lease
                # needs nothing: we no longer own the row)
                out.outcome = result.status
                if result.write_lost:
                    self._log_write_lost(out, "fail")

    async def _execute(self, job: JobRow) -> RunResult:
        if job.kind == "parity":
            return await run_parity(job, self.uow)
        loader_cls = get_loader(job.source_system, job.entity)
        try:
            # Missing credentials in ``make_client`` or a loader that cannot be built: a failed
            # attempt, not a job left running until its lease expires.
            session = self.pool.session_for(loader_cls)
            loader = loader_cls()
        except (
            FeedNotRegisteredError,
            UnknownLoaderError,
            InvalidJobRequestError,
            FeedDisabledError,
        ):
            raise  # classified by ``_handle`` itself (fail at once / release), keeping their code
        except Exception as exc:
            _raise_if_cancelling()
            raise _SetupError from exc
        return await run_job(
            loader, job, self.uow, session, batch_size=self.settings.ingest_batch_size
        )

    async def _release(self, owner: str, job: JobRow, reason: str, out: _JobOutcome) -> None:
        """The job did not run (``shutdown``, or its feed was switched off / paused after the claim:
        ``feed_disabled``): back to 'queued' at once. Claiming costs no attempt, so nothing is
        refunded or counted."""
        async with self._jobs(owner) as store:
            await store.release(job.job_id, owner)
        out.outcome, out.error_code = "released", None
        log.info("job_released", reason=reason)

    async def _release_after_cancel(self, owner: str, job: JobRow) -> None:
        """Best effort, and never abandoned: the release runs as a task of its own that is awaited to
        its end even if this one is cancelled again meanwhile (the cancel of the run is re-raised by
        the caller, so nothing is lost). It is bounded to half a lease and logs its own failure; on
        failure the lease expires and the next claim reclaims the job from its checkpoint."""
        task = asyncio.create_task(self._release_quietly(owner, job))
        every = self.settings.ingest_lease_s
        loop = asyncio.get_running_loop()
        # An absolute deadline that a cancel of this waiter never moves: re-cancels of the job on
        # the same period (guard, wind-down, slot loop) would otherwise restart the wait for ever.
        next_cancel = loop.time() + every
        try:
            while not task.done():
                with suppress(asyncio.CancelledError):  # never abandons the release
                    await asyncio.wait({task}, timeout=max(0.0, next_cancel - loop.time()))
                if not task.done() and loop.time() >= next_cancel:
                    task.cancel()  # far past its own bound (half a lease): it swallowed the cancel
                    next_cancel = loop.time() + every
        finally:
            if task.done() and not task.cancelled():
                task.exception()  # retrieved: _release_quietly logged it

    async def _release_quietly(self, owner: str, job: JobRow) -> None:
        try:
            async with (
                asyncio.timeout(self.settings.ingest_lease_s / 2),
                self._jobs(owner) as store,
            ):
                # One transaction: release the job and close any load batch still 'running'.
                await store.release_after_cancel(job.job_id, owner)
            log.info("job_released", reason="shutdown_cancelled")
        except Exception as exc:
            self._log_release_failed(exc)
        except asyncio.CancelledError as exc:  # the event loop is being torn down
            self._log_release_failed(exc)
            raise

    @staticmethod
    def _log_release_failed(exc: BaseException) -> None:
        log.error(
            "job_release_failed",
            reason="shutdown_cancelled",
            **error_fields(exc, error_code="job_release_failed"),
            exc_info=exc,
        )

    async def _defer(self, owner: str, job: JobRow, error: str | None, out: _JobOutcome) -> None:
        """The run could not start and the job is not at fault (a purge holds its shadow partition's
        lock): requeue counting NO attempt, so a long DETACH only delays shadow jobs and never fails
        them. The delay is the backoff step of the job's consecutive deferrals (capped at
        ``ingest_retry_max_s``, with jitter), so a purge that holds the lock for long is not
        re-polled every few seconds; deferral totalling more than an hour (the delays imposed, not
        a pause or a wait for a place between them) is logged at ERROR."""
        s = self.settings
        now = self._clock()
        horizon = DEFER_ALERT_S + s.ingest_retry_max_s
        self._deferrals = {
            i: d for i, d in self._deferrals.items() if now - d.last <= horizon or i == job.job_id
        }
        prev = self._deferrals.get(job.job_id)
        count = (prev.count if prev else 0) + 1
        # Only the delay the worker imposed counts: a pause, or a wait for a place, in between does not.
        deferred_s = prev.deferred_s + min(now - prev.last, prev.delay) if prev else 0.0
        delay = backoff_delay(
            min(count, MAX_DEFER_STEP), s.ingest_retry_base_s, s.ingest_retry_max_s
        ).total_seconds()
        matched = True
        try:
            async with self._jobs(owner) as store:
                matched = await store.defer(job.job_id, owner, delay, error)
        except Exception as exc:
            # One more try with the same delay. Safe: defer is owner-fenced and needs status
            # 'running', so after a commit whose acknowledgement was lost the retry matches nothing,
            # and the row cannot be ours again meanwhile (the bundle's claims exclude this live id,
            # other slots have another owner). A second failure is the caller's (job_crashed).
            log.warning(
                "job_defer_retried",
                **error_fields(exc, error_code="job_defer_retried"),
            )
            async with self._jobs(owner) as store:
                await store.defer(job.job_id, owner, delay, error)
            # (matched stays True: the first try may have applied, so a refusal now proves nothing)
        if not matched:
            self._log_write_lost(out, "defer")
            return
        self._deferrals[job.job_id] = _Deferral(count, deferred_s, self._clock(), delay)
        out.outcome, out.error_code = "deferred", ERR_RUN_DEFERRED
        deferred_for_s = deferred_s
        log.log(
            logging.ERROR if deferred_for_s > DEFER_ALERT_S else logging.WARNING,
            "job_deferred",
            delay_s=delay,
            attempts=job.attempts,
            deferrals=count,
            deferred_for_s=round(deferred_for_s),
            error_code=ERR_RUN_DEFERRED,
        )

    @staticmethod
    def _log_write_lost(out: _JobOutcome, op: str) -> None:
        """An owner-fenced write matched nothing: the lease was reclaimed first, so the job is
        another worker's now and nothing here was applied (not a retry, a failure or a deferral)."""
        out.outcome, out.error_code = "lost", None
        log.warning("job_write_lost", op=op, reason="lease_lost")

    async def _retry_or_fail(
        self,
        owner: str,
        job: JobRow,
        error: str | None,
        out: _JobOutcome,
        retry_after_s: float | None = None,
        error_code: str = ERR_RUN_FAILED,
    ) -> None:
        s = self.settings
        now = datetime.now(UTC)
        # ``job.attempts`` counts earlier failures (claiming costs nothing); this run just failed.
        failed = job.attempts + 1
        decision = decide_retry(
            failed, job.max_attempts, now, s.ingest_retry_base_s, s.ingest_retry_max_s
        )
        delay_s = decision.delay_s
        if delay_s is not None and retry_after_s is not None:
            # The source asked for a wait: honour it (up to 25% more, jittered, so that every job and
            # process of a source that said 429 does not resume at the same instant), never beyond
            # our own cap. A wait the cap can honour (up to and including it) is never shortened.
            cap = s.ingest_retry_max_s
            if retry_after_s > cap:
                lo, hi = cap * (1 - RETRY_AFTER_JITTER), cap  # beyond the cap: spread below it
            else:
                lo, hi = retry_after_s, min(cap, retry_after_s * (1 + RETRY_AFTER_JITTER))
            delay_s = max(delay_s, lo + _RNG() * (hi - lo))
        async with self._jobs(owner) as store:
            if decision.requeue and delay_s is not None:
                matched = await store.requeue(job.job_id, owner, delay_s, error)
            else:
                matched = await store.fail(job.job_id, owner, error)
        if not matched:
            self._log_write_lost(out, "requeue" if decision.requeue else "fail")
        elif decision.requeue:
            out.outcome, out.error_code = "retry", error_code
            log.warning("job_retry", attempt=failed, max_attempts=job.max_attempts,
                        delay_s=delay_s, retry_after_s=retry_after_s,
                        not_before=now + timedelta(seconds=delay_s or 0))  # fmt: skip
        else:
            out.outcome, out.error_code = "failed", error_code
            log.warning("job_failed", attempt=failed, max_attempts=job.max_attempts,
                        error_code=error_code, outcome="failure")  # fmt: skip

    async def _fail(self, owner: str, job: JobRow, error: str, out: _JobOutcome) -> bool:
        """End the job 'failed' now. False (and the outcome 'lost') when the fence matched nothing."""
        async with self._jobs(owner) as store:
            matched = await store.fail(job.job_id, owner, error)
        if not matched:
            self._log_write_lost(out, "fail")
        return matched

    async def _slot(self, slot: int, once: bool, stop: asyncio.Event) -> None:
        owner = self.owner_for(slot)
        while not stop.is_set():
            claimed_at = self._clock()  # the leases start after this
            try:
                jobs = await self.claim_bundle(owner)
            except Exception as exc:  # a database blip must not take the slot down
                _raise_if_cancelling()
                log.error(
                    "claim_failed",
                    worker=self.worker_id,
                    lease_owner=owner,
                    **error_fields(exc, error_code=ERR_CLAIM_FAILED),
                    exc_info=exc,
                )
                if once:
                    raise
                jobs = []
            if not jobs:
                if once:
                    return
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=self.settings.ingest_poll_s)
                continue
            await self.run_bundle(owner, jobs, stop, claimed_at)

    def check_pool_size(self, concurrency: int) -> None:
        """Every concurrent bundle holds a connection per job (a page transaction) plus one for its
        heartbeat; one more serves claim/reclaim. Fail at start rather than stall under load."""
        s = self.settings
        need = concurrency * (s.ingest_bundle_max + 1) + 1
        have = s.db_pool_size + s.db_max_overflow
        if have < need:
            raise ValueError(
                f"database pool too small for the worker: db_pool_size + db_max_overflow = {have}, "
                f"but concurrency {concurrency} x (ingest_bundle_max {s.ingest_bundle_max} + 1) + 1 "
                f"= {need} connections are needed; raise CEM_DB_POOL_SIZE / CEM_DB_MAX_OVERFLOW or "
                "lower the concurrency or CEM_INGEST_BUNDLE_MAX"
            )

    async def _run_slots(self, concurrency: int, once: bool, stop: asyncio.Event) -> None:
        """Run the slots; when one fails or is cancelled (or this is cancelled) cancel the others and
        wait until every one is done (re-cancelling each lease), so nothing runs on once the caller
        closes the pool. Then raise the first failure."""
        slots = [asyncio.create_task(self._slot(i, once, stop)) for i in range(concurrency)]
        first: BaseException | None = None
        try:
            pending = set(slots)
            while pending and first is None:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for slot in slots:
                    if slot in done:
                        first = asyncio.CancelledError() if slot.cancelled() else slot.exception()
                        if first is not None:
                            break
        finally:
            await cancel_and_wait(slots, self.settings.ingest_lease_s)
        if first is not None:
            raise first

    async def run(
        self, concurrency: int = 1, *, once: bool = False, stop: asyncio.Event | None = None
    ) -> None:
        """``concurrency`` bundles at a time. ``once`` drains what is due and returns."""
        self.check_pool_size(concurrency)
        stop = stop or asyncio.Event()
        started = time.monotonic()
        log.info("worker_started", worker=self.worker_id, concurrency=concurrency, once=once)
        reason = "error"
        try:
            await self._run_slots(concurrency, once, stop)
            reason = "stop" if stop.is_set() else "drained"
        except asyncio.CancelledError:
            reason = "cancelled"
            raise
        finally:
            await self.pool.aclose()
            log.info(
                "worker_stopped",
                worker=self.worker_id,
                reason=reason,
                duration_ms=round((time.monotonic() - started) * 1000),
            )
