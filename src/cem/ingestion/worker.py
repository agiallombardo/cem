"""Worker: claims a bundle of due jobs of one source system and runs them.

* Claiming is ``UPDATE ... FOR UPDATE SKIP LOCKED`` with a lease; a heartbeat renews it and an
  expired lease is reclaimed (crash recovery). No advisory locks (transaction-mode pooler).
* One bundle = jobs of one source system, run concurrently through ONE shared rate limit and
  concurrency cap (``SessionPool``, per process); loaders with the same ``bundle_key`` share one
  HTTP client. Bundles are formed by the claim SQL (one anchor source system, priority order,
  ``ingest_bundle_max``), not in Python.
* Refill: when a job of a bundle ends (and the worker is not stopping) its place is offered to more
  due jobs of the SAME source system, up to ``ingest_bundle_max`` running at once, so one long job
  (a multi-day backfill, a full_compare sweep) does not leave the slot's other places idle until the
  whole bundle ends. The places never exceed ``ingest_bundle_max``, which is what
  ``check_pool_size`` sized the connections for, and the source's rate and concurrency limits stay
  in the shared ``SessionPool``.
* A failed run is retried with exponential backoff + jitter (``not_before``) until ``max_attempts``
  failed attempts. An attempt is counted when a run ends in error or a lease is reclaimed (a crash);
  claiming, pause/resume, shutdown release and a switched-off feed cost nothing. All lease and
  backoff times use the database clock (seconds are passed, never worker timestamps).
* Lease ownership: every worker write to a running job (heartbeat, requeue, fail; the runner's
  ``end_job``) is ``WHERE lease_owner = :me``. The runner's per-unit gate re-reads ownership and
  stops with ``lost``, and renews the lease itself at the end of each unit when it is due, so a unit
  that is busy holds its own lease. The heartbeat renews idle jobs; a row it skips because our own
  unit has it locked counts as still ours (the gate fences that unit), and only a job whose owner
  changed or that left 'running' is reported lost and cancelled. The whole bundle is fenced if no
  heartbeat succeeded for a full lease (the lease is then gone anyway).
* Shutdown: when ``stop`` is set, no new bundle is claimed, claimed-but-unstarted jobs are
  requeued, and running jobs get ``ingest_shutdown_grace_s`` to finish before being cancelled. A
  cancelled job's open page rolls back (the checkpoint is the last committed page) and the runner
  closes its load batch while unwinding; the worker then releases the job (owner-fenced, no attempt)
  and, in the same transaction, closes any load batch of the job still 'running' ('stopped', 'worker
  shutdown': the runner's own close can fail or be cut short), so it is claimable at once. If that
  release fails, the lease expires and the next claim reclaims it.
"""

from __future__ import annotations

import asyncio
import logging
import os
import secrets
import socket
import time
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import ClassVar, Protocol

import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.config import Settings
from cem.db.transaction import transaction
from cem.ingestion.errors import FeedDisabledError, FeedNotRegisteredError, InvalidJobRequestError
from cem.ingestion.jobs import JobStore
from cem.ingestion.parity_store import run_parity
from cem.ingestion.registry import UnknownLoaderError, get_loader
from cem.ingestion.runner import RunResult, describe_error, run_job
from cem.ingestion.scheduling import decide_retry
from cem.ingestion.session import SessionPool
from cem.ingestion.store import JobRow, UnitOfWork, sql_unit_of_work
from cem.logging import error_fields

log = structlog.get_logger(__name__)

#: Stable ``error_code`` values of the worker's own failure events.
ERR_RUN_FAILED = "run_failed"
ERR_JOB_CRASHED = "job_crashed"
ERR_CLAIM_FAILED = "claim_failed"
ERR_HEARTBEAT_FAILED = "heartbeat_failed"
ERR_LEASE_EXPIRED = "lease_expired_unrenewed"
ERR_LEASE_NOT_RENEWED = "lease_not_renewed"


@dataclass(slots=True)
class _JobOutcome:
    """What happened to one job in this worker: filled while it runs, emitted once as
    ``job_completed`` (the job's wide event). Never a lease-expiry guess: only what we observed."""

    outcome: str = "failed"  # succeeded | failed | retry | paused | cancelled | lost | released
    error_code: str | None = None
    load_batch_id: int | None = None


def new_worker_id() -> str:
    """Stable for the life of the process, unique across processes and hosts."""
    return f"{socket.gethostname()}:{os.getpid()}:{secrets.token_hex(4)}"


class JobsPort(Protocol):
    """The slice of ``JobStore`` the worker uses (a seam for tests)."""

    async def reclaim_expired(self) -> list[int]: ...
    async def claim(
        self, owner: str, lease_s: float, limit: int, source_system_id: int | None = None
    ) -> list[JobRow]: ...
    async def heartbeat(self, owner: str, job_ids: Sequence[int], lease_s: float) -> set[int]: ...
    async def requeue(self, job_id: int, owner: str, delay_s: float, error: str | None) -> None: ...
    async def fail(self, job_id: int, owner: str, error: str | None) -> None: ...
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
        commits, so a unit of work that skips it lets a long unit's lease lapse."""
        self.engine = engine
        self.settings = settings
        self.pool = pool
        self.uow = unit_of_work or sql_unit_of_work(engine)
        self.worker_id = worker_id or new_worker_id()
        self._jobs = jobs or self._sql_jobs
        self._clock = clock
        self._lost: set[int] = set()  # jobs cancelled because their lease could not be renewed

    @asynccontextmanager
    async def _sql_jobs(self, owner: str) -> AsyncIterator[JobsPort]:
        async with transaction(self.engine, f"worker:{owner}") as conn:
            yield JobStore(conn)

    def owner_for(self, slot: int) -> str:
        """The ``lease_owner`` of one slot: unique per process and slot."""
        return f"{self.worker_id}:{slot}"

    async def claim_bundle(self, owner: str) -> list[JobRow]:
        async with self._jobs(owner) as store:
            await store.reclaim_expired()
            return await store.claim(
                owner, self.settings.ingest_lease_s, self.settings.ingest_bundle_max
            )

    async def _heartbeat(
        self, owner: str, active: set[int], tasks: dict[int, asyncio.Task[None]]
    ) -> None:
        """Renew the lease every ``ingest_heartbeat_s`` (settings keep it <= lease / 3).

        A job the renewal does not return (reclaimed, or no longer ours) is cancelled so it cannot
        write another page. If no renewal succeeded for a whole lease, every job of the bundle is
        cancelled: the leases have expired and another worker may already own them.
        """
        s = self.settings
        last_ok = self._clock()
        while True:
            await asyncio.sleep(s.ingest_heartbeat_s)
            ids = sorted(active)
            if not ids:
                last_ok = self._clock()
                continue
            try:
                async with self._jobs(owner) as store:
                    alive = await store.heartbeat(owner, ids, s.ingest_lease_s)
            except Exception as exc:
                log.warning(
                    "heartbeat_failed",
                    worker=self.worker_id,
                    lease_owner=owner,
                    **error_fields(exc, error_code=ERR_HEARTBEAT_FAILED),
                    exc_info=exc,
                )
                if self._clock() - last_ok >= s.ingest_lease_s:
                    log.error(
                        "lease_expired_unrenewed",
                        worker=self.worker_id,
                        lease_owner=owner,
                        job_ids=ids,
                        error_code=ERR_LEASE_EXPIRED,
                    )
                    for job_id in ids:
                        if job_id in active:
                            self._cancel_lost(tasks, job_id)
                continue
            last_ok = self._clock()
            # Only a job still running after the await: one that ended (or was released) meanwhile
            # is not lost, and must not poison ``_lost`` for a later job with the same id.
            for lost in (set(ids) - alive) & active:
                log.warning("lease_not_renewed", job_id=lost, error_code=ERR_LEASE_NOT_RENEWED)
                self._cancel_lost(tasks, lost)

    def _cancel_lost(self, tasks: dict[int, asyncio.Task[None]], job_id: int) -> None:
        """Cancel a job whose lease is gone; ``_run_one`` reports it as ``lost``, not ``cancelled``."""
        self._lost.add(job_id)
        self._cancel(tasks, job_id)

    @staticmethod
    def _cancel(tasks: dict[int, asyncio.Task[None]], job_id: int) -> None:
        task = tasks.get(job_id)
        if task is not None and not task.done():
            task.cancel()

    async def _stop_after_grace(
        self, stop: asyncio.Event, tasks: dict[int, asyncio.Task[None]]
    ) -> None:
        await stop.wait()
        await asyncio.sleep(self.settings.ingest_shutdown_grace_s)
        for job_id in list(tasks):
            self._cancel(tasks, job_id)

    async def _refill(self, owner: str, source_system_id: int, free: int) -> list[JobRow]:
        """Claim up to ``free`` more due jobs of ``source_system_id`` for the places a finished job
        left. A database blip is logged and means no refill now: the slot claims again when the
        bundle ends, and another job's end tries again."""
        try:
            async with self._jobs(owner) as store:
                return await store.claim(
                    owner, self.settings.ingest_lease_s, free, source_system_id=source_system_id
                )
        except Exception as exc:
            log.error(
                "claim_failed",
                worker=self.worker_id,
                lease_owner=owner,
                refill=True,
                **error_fields(exc, error_code=ERR_CLAIM_FAILED),
                exc_info=exc,
            )
            return []

    async def run_bundle(
        self, owner: str, jobs: list[JobRow], stop: asyncio.Event | None = None
    ) -> None:
        """Run the claimed jobs concurrently; as one ends, refill its place with more due jobs of
        the same source system (see the module docstring). One job's failure never touches its
        siblings. Returns when no job is left running."""
        active = {j.job_id for j in jobs}
        tasks: dict[int, asyncio.Task[None]] = {}
        running: set[asyncio.Task[None]] = set()
        source_system_id = jobs[0].source_system_id
        beat = asyncio.create_task(self._heartbeat(owner, active, tasks))
        guard = asyncio.create_task(self._stop_after_grace(stop, tasks)) if stop else None
        log.info(
            "bundle_claimed",
            worker=self.worker_id,
            lease_owner=owner,
            job_ids=sorted(active),
            source_system=jobs[0].source_system,
        )

        def spawn(j: JobRow) -> None:
            task = asyncio.create_task(self._run_one(owner, j, active, stop))
            tasks[j.job_id] = task
            running.add(task)

        try:
            for j in jobs:
                spawn(j)
            while running:
                finished, _ = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
                running -= finished
                for task in finished:
                    if not task.cancelled():
                        task.exception()  # retrieved: _run_one already logged it
                free = self.settings.ingest_bundle_max - len(running)
                if free <= 0 or (stop is not None and stop.is_set()):
                    continue
                more = await self._refill(owner, source_system_id, free)
                if more:
                    # Registered before any of them runs, so the heartbeat renews them at once.
                    active.update(j.job_id for j in more)
                    log.info(
                        "bundle_refilled",
                        worker=self.worker_id,
                        lease_owner=owner,
                        job_ids=sorted(j.job_id for j in more),
                        source_system=more[0].source_system,
                    )
                    for j in more:
                        spawn(j)
        finally:
            for task in running:  # the bundle itself was cancelled: cancel its jobs too
                task.cancel()
            if running:
                await asyncio.gather(*running, return_exceptions=True)
            for t in (beat, guard):
                if t is not None:
                    t.cancel()
                    with suppress(asyncio.CancelledError):
                        await t

    async def _run_one(
        self, owner: str, job: JobRow, active: set[int], stop: asyncio.Event | None = None
    ) -> None:
        """One job = one boundary: per-job context bound for every event inside this task, and
        exactly one ``job_completed`` in ``finally`` (whatever happens, including cancellation)."""
        out = _JobOutcome()
        started = time.monotonic()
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
                lost = job.job_id in self._lost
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
                active.discard(job.job_id)
                self._lost.discard(job.job_id)
                self._log_completed(out, started)

    # ``outcome`` uses the logging standard's shared enum (see cem.logging), the same values
    # request and audit events use; ``result`` keeps the job-specific detail.
    _SHARED_OUTCOME: ClassVar[Mapping[str, str]] = {
        "succeeded": "success",
        "failed": "failure",
        "retry": "failure",
        "lost": "failure",
        "paused": "cancelled",
        "cancelled": "cancelled",
        "released": "cancelled",
    }

    @classmethod
    def _log_completed(cls, out: _JobOutcome, started: float) -> None:
        level = {"failed": logging.ERROR, "retry": logging.WARNING, "lost": logging.WARNING}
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
            await self._fail(owner, job, describe_error(exc))
            out.outcome, out.error_code = "failed", code
            log.warning("job_failed", error_code=code, outcome="failure")
        except FeedDisabledError:
            # switched off after the claim: wait queued, no cost
            await self._release(owner, job, "feed_disabled", out)
        else:
            out.load_batch_id = result.load_batch_id
            if result.status == "failed" and result.retryable:
                await self._retry_or_fail(owner, job, result.error, out)
            elif result.status == "failed":  # not retryable: the runner already ended the job
                out.outcome, out.error_code = "failed", ERR_RUN_FAILED
                log.warning("job_failed", error_code=ERR_RUN_FAILED, outcome="failure")
            else:
                # succeeded / paused / cancelled / lost were recorded by the runner (a lost lease
                # needs nothing: we no longer own the row)
                out.outcome = result.status

    async def _execute(self, job: JobRow) -> RunResult:
        if job.kind == "parity":
            return await run_parity(job, self.uow)
        loader_cls = get_loader(job.source_system, job.entity)
        session = self.pool.session_for(loader_cls)
        return await run_job(
            loader_cls(), job, self.uow, session, batch_size=self.settings.ingest_batch_size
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
        """Best effort, shielded from a second cancel: on failure the lease expires and the next
        claim reclaims the job from its checkpoint, as it always did."""
        try:
            await asyncio.shield(self._release_quietly(owner, job))
        except Exception as exc:
            log.error(
                "job_release_failed",
                reason="shutdown_cancelled",
                **error_fields(exc, error_code="job_release_failed"),
                exc_info=exc,
            )

    async def _release_quietly(self, owner: str, job: JobRow) -> None:
        async with self._jobs(owner) as store:
            # One transaction: release the job and close any load batch still 'running'.
            await store.release_after_cancel(job.job_id, owner)
        log.info("job_released", reason="shutdown_cancelled")

    async def _retry_or_fail(
        self, owner: str, job: JobRow, error: str | None, out: _JobOutcome
    ) -> None:
        s = self.settings
        now = datetime.now(UTC)
        # ``job.attempts`` counts earlier failures (claiming costs nothing); this run just failed.
        failed = job.attempts + 1
        decision = decide_retry(
            failed, job.max_attempts, now, s.ingest_retry_base_s, s.ingest_retry_max_s
        )
        async with self._jobs(owner) as store:
            if decision.requeue and decision.delay_s is not None:
                await store.requeue(job.job_id, owner, decision.delay_s, error)
            else:
                await store.fail(job.job_id, owner, error)
        if decision.requeue:
            out.outcome, out.error_code = "retry", ERR_RUN_FAILED
            log.warning("job_retry", attempt=failed, max_attempts=job.max_attempts,
                        delay_s=decision.delay_s, not_before=decision.not_before)  # fmt: skip
        else:
            out.outcome, out.error_code = "failed", ERR_RUN_FAILED
            log.warning("job_failed", attempt=failed, max_attempts=job.max_attempts,
                        error_code=ERR_RUN_FAILED, outcome="failure")  # fmt: skip

    async def _fail(self, owner: str, job: JobRow, error: str) -> None:
        async with self._jobs(owner) as store:
            await store.fail(job.job_id, owner, error)

    async def _slot(self, slot: int, once: bool, stop: asyncio.Event) -> None:
        owner = self.owner_for(slot)
        while not stop.is_set():
            try:
                jobs = await self.claim_bundle(owner)
            except Exception as exc:  # a database blip must not take the slot down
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
            await self.run_bundle(owner, jobs, stop)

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
            await asyncio.gather(*(self._slot(i, once, stop) for i in range(concurrency)))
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
