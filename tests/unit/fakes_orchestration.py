"""In-memory stand-ins for the job queue (``JobStore``) used by the worker and scheduler tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any

from cem.ingestion.jobs import EnqueueResult
from cem.ingestion.scheduling import FeedState
from cem.ingestion.store import JobRow
from tests.unit.fakes import make_job


@dataclass
class Rec:
    row: JobRow
    status: str = "queued"
    lease_owner: str | None = None
    lease_until: datetime | None = None
    not_before: datetime | None = None
    last_error: str | None = None
    attempts: int = 0


@dataclass
class FakeJobDB:
    """Mirrors the SQL contract: claim sets the lease (database clock = ``now()``) and does NOT count
    an attempt; requeue/fail count one (a run that ended in error); release counts nothing; every
    write to a running job applies only when ``lease_owner`` matches (otherwise it is recorded as
    refused)."""

    jobs: dict[int, Rec] = field(default_factory=dict)
    claims: list[tuple[str, int]] = field(default_factory=list)  # (owner, n jobs claimed)
    reclaims: int = 0  # calls of reclaim_expired
    reclaimed: list[int] = field(default_factory=list)  # job ids reclaimed for an expired lease
    heartbeats: list[tuple[str, list[int], datetime]] = field(default_factory=list)
    refused: list[tuple[str, int]] = field(default_factory=list)  # writes the owner guard blocked
    fail_ops: dict[str, Exception] = field(default_factory=dict)  # op name -> raise once
    always_fail_ops: dict[str, Exception] = field(default_factory=dict)
    feeds: list[FeedState] = field(default_factory=list)
    enqueued: list[dict[str, Any]] = field(default_factory=list)
    released_after_cancel: list[int] = field(default_factory=list)
    unclaimable: set[int] = field(
        default_factory=set
    )  # jobs of a feed switched off: skipped by claim

    def add(self, job_id: int, *, source_system: str = "salesforce", **kw: Any) -> Rec:
        row = make_job(job_id=job_id, source_system=source_system, status="queued",
                       lease_owner=None, attempts=0, **kw)  # fmt: skip
        rec = Rec(row)
        self.jobs[job_id] = rec
        return rec

    def steal(self, job_id: int, new_owner: str = "other-worker") -> None:
        """Simulate a reclaim: someone else now owns the job."""
        self.jobs[job_id].lease_owner = new_owner

    @staticmethod
    def now() -> datetime:
        return datetime.now(UTC)

    def _maybe_raise(self, op: str) -> None:
        if op in self.always_fail_ops:
            raise self.always_fail_ops[op]
        if op in self.fail_ops:
            raise self.fail_ops.pop(op)

    def status(self, job_id: int) -> str:
        return self.jobs[job_id].status

    @asynccontextmanager
    async def tx(self, owner: str) -> AsyncIterator[FakeJobStore]:
        yield FakeJobStore(self)


class FakeJobStore:
    def __init__(self, db: FakeJobDB) -> None:
        self.db = db

    # ---- worker -------------------------------------------------------------------------------

    async def reclaim_expired(
        self, live_owner: str | None = None, live_ids: Sequence[int] = ()
    ) -> list[int]:
        """Models ``_RECLAIM``: a running job whose lease lapsed (database clock) goes back to
        'queued' at once, costing an attempt; a row of ``live_owner`` whose id is in ``live_ids``
        is left alone."""
        db = self.db
        db._maybe_raise("reclaim")
        db.reclaims += 1
        now = db.now()
        out: list[int] = []
        for r in db.jobs.values():
            if r.status != "running" or r.lease_until is None or r.lease_until >= now:
                continue
            if live_owner is not None and r.lease_owner == live_owner and r.row.job_id in live_ids:
                continue
            r.status, r.lease_owner, r.lease_until = "queued", None, None
            r.attempts += 1
            r.not_before, r.last_error = now, "worker lease expired"
            out.append(r.row.job_id)
        db.reclaimed.extend(out)
        return out

    async def claim(
        self, owner: str, lease_s: float, limit: int, exclude_ids: Sequence[int] = ()
    ) -> list[JobRow]:
        db = self.db
        db._maybe_raise("claim")
        now = db.now()
        lease_until = now + timedelta(seconds=lease_s)
        due = sorted(
            (r for r in db.jobs.values()
             if r.status == "queued" and r.row.job_id not in db.unclaimable
             and r.row.job_id not in exclude_ids
             and (r.not_before is None or r.not_before <= now)),
            key=lambda r: (-r.row.priority, r.row.job_id),
        )  # fmt: skip
        if not due:
            db.claims.append((owner, 0))
            return []
        system = due[0].row.source_system
        out: list[JobRow] = []
        for r in [r for r in due if r.row.source_system == system][:limit]:
            r.status, r.lease_owner, r.lease_until = "running", owner, lease_until
            out.append(replace(r.row, status="running", lease_owner=owner, attempts=r.attempts))
        db.claims.append((owner, len(out)))
        return out

    async def heartbeat(self, owner: str, job_ids: Sequence[int], lease_s: float) -> set[int]:
        db = self.db
        db._maybe_raise("heartbeat")
        lease_until = db.now() + timedelta(seconds=lease_s)
        db.heartbeats.append((owner, list(job_ids), lease_until))
        alive = set()
        for i in job_ids:
            r = db.jobs[i]
            if r.lease_owner == owner and r.status == "running":
                r.lease_until = lease_until
                alive.add(i)
        return alive

    def _owned(self, op: str, job_id: int, owner: str) -> Rec | None:
        self.db._maybe_raise(op)
        r = self.db.jobs[job_id]
        if r.lease_owner != owner or r.status != "running":
            self.db.refused.append((op, job_id))
            return None
        return r

    async def requeue(self, job_id: int, owner: str, delay_s: float, error: str | None) -> bool:
        if r := self._owned("requeue", job_id, owner):
            r.status, r.lease_owner, r.lease_until = "queued", None, None
            r.not_before, r.last_error = self.db.now() + timedelta(seconds=delay_s), error
            r.attempts += 1
            return True
        return False

    async def defer(self, job_id: int, owner: str, delay_s: float, error: str | None) -> bool:
        if r := self._owned("defer", job_id, owner):
            r.status, r.lease_owner, r.lease_until = "queued", None, None  # nothing counted
            r.not_before, r.last_error = self.db.now() + timedelta(seconds=delay_s), error
            return True
        return False

    async def release(self, job_id: int, owner: str) -> None:
        if r := self._owned("release", job_id, owner):
            r.status, r.lease_owner, r.lease_until = "queued", None, None  # nothing counted

    async def release_after_cancel(self, job_id: int, owner: str) -> bool:
        """Release (op ``release``) and close the job's running batches, in one step."""
        if r := self._owned("release", job_id, owner):
            r.status, r.lease_owner, r.lease_until = "queued", None, None  # nothing counted
            self.db.released_after_cancel.append(job_id)
            return True
        return False

    async def fail(self, job_id: int, owner: str, error: str | None) -> bool:
        if r := self._owned("fail", job_id, owner):
            r.status, r.lease_owner, r.lease_until, r.last_error = "failed", None, None, error
            r.attempts += 1
            return True
        return False

    # ---- scheduler ----------------------------------------------------------------------------

    async def feed_states(self) -> list[FeedState]:
        self.db._maybe_raise("feed_states")
        active = {
            (r.row.source_system_id, r.row.entity)
            for r in self.db.jobs.values()
            if r.status in ("queued", "running", "paused")
        }
        return [replace(f, has_active_job=f.has_active_job or (f.source_system_id, f.entity) in active)
                for f in self.db.feeds]  # fmt: skip

    async def enqueue(
        self, *, kind: str, source_system_id: int, entity: str, **kw: Any
    ) -> EnqueueResult:
        db = self.db
        db._maybe_raise("enqueue")
        for r in db.jobs.values():
            if (r.row.source_system_id, r.row.entity) == (source_system_id, entity) and (
                r.status in ("queued", "running", "paused")
            ):
                return EnqueueResult(r.row.job_id, False, True, r.status)
        job_id = max(db.jobs, default=0) + 1
        sys_code = next(
            (f.source_system for f in db.feeds if f.source_system_id == source_system_id), "x"
        )
        db.add(
            job_id,
            source_system=sys_code,
            kind=kind,
            source_system_id=source_system_id,
            entity=entity,
        )
        db.enqueued.append({"job_id": job_id, "kind": kind, "entity": entity, **kw})
        return EnqueueResult(job_id, True, False, "queued")
