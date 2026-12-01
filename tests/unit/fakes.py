"""A transactional fake of LandingStore: writes apply only when the transaction commits."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, ClassVar

from sqlalchemy.exc import IntegrityError, OperationalError

from cem.ingestion.base import FetchContext, Loader, Page, SourceRecord
from cem.ingestion.hashing import payload_hash
from cem.ingestion.store import (
    FC_SENTINEL,
    Checkpoint,
    FeedInfo,
    FullCompareState,
    JobGate,
    JobRow,
    Reject,
    WriteRow,
)

LANDING = FeedInfo(1, 10, "account", "landing", True, None)
CORE = FeedInfo(2, 10, "alert", "core", True, None)
NOW = datetime(2026, 11, 27, 12, tzinfo=UTC)
DAY = timedelta(days=1)


def make_job(kind: str = "manual", **kw: Any) -> JobRow:
    base: dict[str, Any] = {
        "job_id": 1, "kind": kind, "source_system_id": 10, "source_system": "salesforce",
        "entity": "account", "status": "running", "priority": 100, "requested_by": "jane",
        "start_watermark": None, "window_from": None, "window_to": None, "attempts": 1,
        "max_attempts": 5, "lease_owner": "w1", "control_request": None,
    }  # fmt: skip
    base.update(kw)
    return JobRow(**base)


class FakePgError(Exception):
    """A driver error carrying a SQLSTATE, like psycopg's."""

    def __init__(self, message: str, sqlstate: str, constraint_name: str | None = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        # psycopg's server errors carry the server's fields in ``diag``
        self.diag = SimpleNamespace(
            sqlstate=sqlstate, message_primary=message, constraint_name=constraint_name
        )


class FakeSavepoint:
    def __init__(self, store: FakeStore) -> None:
        self.store = store
        self.mark = 0

    async def __aenter__(self) -> None:
        self.mark = len(self.store.ops)

    async def __aexit__(self, exc_type: Any, *_: Any) -> None:
        if exc_type is not None:
            del self.store.ops[self.mark :]
            self.store.world.events.append("rollback_to_savepoint")


class FakeStore:
    def __init__(self, world: World, tx: int) -> None:
        self.world, self.tx = world, tx
        self.ops: list[Callable[[], None]] = []

    def _log(self, event: str) -> None:
        self.ops.append(lambda: self.world.events.append(f"tx{self.tx}:{event}"))

    def savepoint(self) -> FakeSavepoint:
        return FakeSavepoint(self)

    async def find_feed(self, source_system: str, entity: str) -> FeedInfo | None:
        return self.world.feed

    async def start_batch(self, feed: FeedInfo, load_kind: str) -> int:
        w = self.world
        w.next_batch += 1
        batch_id = w.next_batch
        self.ops.append(
            lambda: w.batches.__setitem__(batch_id, {"load_kind": load_kind, "status": "running"})
        )
        self._log(f"start_batch:{load_kind}")
        return batch_id

    async def link_batch(self, job_id: int, batch_id: int) -> None:
        self.ops.append(lambda: self.world.linked.append((job_id, batch_id)))

    async def get_watermark(self, feed: FeedInfo) -> str | None:
        return self.world.cursor

    async def load_checkpoint(self, job_id: int) -> Checkpoint:
        return self.world.checkpoints.get(job_id, Checkpoint())

    async def save_checkpoint(self, job_id: int, cp: Checkpoint) -> None:
        self.ops.append(lambda: self.world.checkpoints.__setitem__(job_id, cp))
        self._log(f"checkpoint:{cp.pages_done}")

    async def job_gate(self, job_id: int, owner: str | None = None) -> JobGate:
        w = self.world
        w.control_reads.append(self.tx)
        if w.on_control_read is not None:
            w.on_control_read(len(w.control_reads))
        return JobGate(w.job_status, w.job_owner, w.control_request, w.control_requested_by)

    async def job_control(
        self, job_id: int, owner: str | None = None
    ) -> tuple[str, str | None, str | None]:
        gate = await self.job_gate(job_id, owner)
        return gate.status, gate.lease_owner, gate.control_request

    async def record_honoured(self, job_id: int, action: str, actor: str | None) -> None:
        self.ops.append(lambda: self.world.honoured.append((job_id, action, actor)))
        self._log(f"honoured:{action}:{actor}")

    async def record_dropped(self, job_id: int, action: str, actor: str | None) -> None:
        self.ops.append(lambda: self.world.dropped.append((job_id, action, actor)))
        self._log(f"dropped:{action}:{actor}")

    async def release_job(self, job_id: int, owner: str) -> None:
        self.ops.append(lambda: self.world.released.append((job_id, owner)))
        self._log("release_job")

    async def fail_job(self, job_id: int, owner: str, error: str | None) -> bool:
        if self.world.fail_refused:  # the owner fence matched nothing
            return False
        self.ops.append(lambda: self.world.failed_jobs.append((job_id, owner, error)))
        self._log("fail_job")
        return True

    async def current_state(
        self, feed: FeedInfo, keys: Sequence[str]
    ) -> dict[str, tuple[bytes, bool]]:
        return {k: v for k, v in self.world.current.items() if k in keys}

    async def write_records(
        self,
        feed: FeedInfo,
        batch_id: int,
        rows: Sequence[WriteRow],
        received_at: datetime,
        *,
        backfill: bool = False,
    ) -> int:
        """Mimics the SQL: current is upserted first and only changed keys get history (last version
        of a key wins); a backfill never moves current, it only creates a missing one."""
        w = self.world
        w.write_calls += 1
        for r in rows:
            key = r.record.source_key
            if key == "poison":
                raise IntegrityError("INSERT", {}, Exception("no partition of relation found"))
            if key == "down":
                raise OperationalError("INSERT", {}, Exception("connection lost"))
            if w.fail_keys.get(key) == "ENCODE":
                raise UnicodeEncodeError("utf-8", "\ud83d", 0, 1, "surrogates not allowed")
            if key in w.fail_keys:
                # "23514" (no constraint name: partition routing) or "23514/some_check"
                state, _, constraint = w.fail_keys[key].partition("/")
                raise IntegrityError(
                    "INSERT", {}, FakePgError("no partition found", state, constraint or None)
                )
        latest = {r.record.source_key: r for r in rows}
        written: list[WriteRow] = []
        new_current: dict[str, tuple[bytes, bool]] = {}
        for key, r in latest.items():
            state = (r.payload_hash, r.record.is_deleted)
            current = w.current.get(key)
            if backfill:
                if current is None:
                    new_current[key] = state
                    written.append(r)
                elif current != state:
                    written.append(r)  # history only: current stays
            elif current != state:
                new_current[key] = state
                written.append(r)

        def apply() -> None:
            w.written.extend(written)
            w.current.update(new_current)

        self.ops.append(apply)
        self._log(f"write:{[r.record.source_key for r in written]}")
        return len(written)

    async def ensure_shadow_partition(self, job_id: int) -> None:
        if self.world.ensure_error is not None:
            raise self.world.ensure_error
        self.world.shadow_partitions.append(job_id)
        self._log(f"ensure_shadow_partition:{job_id}")

    async def write_shadow(self, job_id: int, rows: Sequence[WriteRow]) -> int:
        if job_id not in self.world.shadow_partitions:
            raise IntegrityError(
                "INSERT", {}, FakePgError("no partition of relation found for row", "23514", None)
            )
        self.ops.append(lambda: self.world.shadow.extend(rows))
        self._log(f"shadow:{[r.record.source_key for r in rows]}")
        return len(rows)

    # ---- full_compare (mutates the world at once: these tests do not roll back) -----------------

    async def fc_begin(self, job_id: int) -> FullCompareState:
        w = self.world
        w.fc.setdefault(
            job_id, {"started_at": NOW, "phase": "paging", "seen_count": 0, "live_count": None,
                     "candidate_count": None, "deleted_count": 0, "sweep_after_key": None,
                     "restarts": 0}
        )  # fmt: skip
        return await self.fc_state(job_id)

    async def fc_get(self, job_id: int) -> FullCompareState | None:
        return await self.fc_state(job_id) if job_id in self.world.fc else None

    async def fc_state(self, job_id: int) -> FullCompareState:
        return FullCompareState(job_id=job_id, **self.world.fc[job_id])

    async def fc_seen_intact(self, state: FullCompareState) -> bool:
        """Like the SQL: nothing recorded = intact; else the pass's sentinel row must exist."""
        return state.seen_count == 0 or FC_SENTINEL in self.world.seen.get(state.job_id, set())

    async def fc_add_seen(
        self, job_id: int, keys: Sequence[str], *, first_page: bool = False
    ) -> int:
        w = self.world
        seen = w.seen.setdefault(job_id, set())
        if first_page:
            seen.add(FC_SENTINEL)
        new = set(keys) - seen
        seen |= new
        w.fc[job_id]["seen_count"] += len(new)
        w.seen_added.append(sorted(keys))
        return len(new)

    async def fc_delete_seen_batch(self, job_id: int, after: str | None = None) -> str | None:
        """Like the SQL: keys after ``after`` in key order, one batch; the last key while the batch
        was full (more may remain), else None."""
        w = self.world
        seen = w.seen.setdefault(job_id, set())
        w.delete_afters.append(after)
        batch = [k for k in sorted(seen) if after is None or k > after][: w.delete_batch]
        seen.difference_update(batch)
        w.delete_batches += 1
        return batch[-1] if len(batch) >= w.delete_batch else None

    async def fc_reset(self, job_id: int) -> None:
        w = self.world
        w.checkpoints[job_id] = Checkpoint()
        st = w.fc[job_id]
        st.update(phase="paging", seen_count=0, live_count=None, candidate_count=None,
                  deleted_count=0, sweep_after_key=None, restarts=st["restarts"] + 1)  # fmt: skip
        w.events.append("fc_restart")

    async def fc_candidates_step(
        self, feed: FeedInfo, state: FullCompareState, batch: int
    ) -> tuple[int, int, bool]:
        w = self.world
        w.candidate_slices += 1
        after = state.sweep_after_key
        keys = sorted(k for k in w.current if after is None or k > after)[:batch]
        seen = w.seen.get(state.job_id, set())
        live_keys = [k for k in keys if not w.current[k][1]]
        resuming = after is not None
        live = ((state.live_count or 0) if resuming else 0) + len(live_keys)
        missing = ((state.candidate_count or 0) if resuming else 0) + len(
            [k for k in live_keys if k not in seen]
        )
        finished = len(keys) < batch
        w.fc[state.job_id].update(
            live_count=live, candidate_count=missing, sweep_after_key=None if finished else keys[-1]
        )
        return live, missing, finished

    async def fc_set_phase(
        self, job_id: int, phase: str, live: int | None, candidates: int | None
    ) -> None:
        self.world.fc[job_id].update(
            phase=phase, live_count=live, candidate_count=candidates, sweep_after_key=None
        )
        self.world.phases.append(phase)

    async def fc_sweep_slice(
        self,
        feed: FeedInfo,
        state: FullCompareState,
        batch_id: int,
        batch: int,
        max_delete_ratio: Decimal,
        always_allow: int,
    ) -> tuple[int, str | None]:
        w = self.world
        w.sweep_slices += 1
        w.sweep_args.append((max_delete_ratio, always_allow))
        failure = w.sweep_fail.pop(w.sweep_slices, None)
        if failure is not None:  # the database's per-slice guard (CF001 / CF002 / CF003)
            raise FakePgError("guard", failure)
        after = state.sweep_after_key
        keys = sorted(k for k in w.current if after is None or k > after)[:batch]
        seen = w.seen.get(state.job_id, set())
        marked = 0
        for k in keys:
            if not w.current[k][1] and k not in seen:
                w.current[k] = (payload_hash({}), True)
                w.swept.append(k)
                marked += 1
        last = keys[-1] if len(keys) == batch else None
        st = w.fc[state.job_id]
        st.update(deleted_count=st["deleted_count"] + marked, sweep_after_key=last,
                  phase="done" if last is None else "sweep")  # fmt: skip
        return marked, last

    async def write_core(self, loader: Loader, rows: Sequence[WriteRow]) -> int:
        for r in rows:
            if r.record.source_key in self.world.fail_keys:
                state, _, constraint = self.world.fail_keys[r.record.source_key].partition("/")
                raise IntegrityError(
                    "INSERT", {}, FakePgError("no partition found", state, constraint or None)
                )
        self._log(f"core:{[r.record.source_key for r in rows]}")
        return len(rows)

    async def reject(
        self, feed: FeedInfo, batch_id: int, rejects: Sequence[Reject], *, backfill: bool = False
    ) -> None:
        self.ops.append(lambda: self.world.rejects.extend(rejects))
        self.ops.append(lambda: self.world.reject_calls.append(backfill))
        self._log(f"reject:{[r.source_key for r in rejects]}")

    async def finish_batch(self, batch_id: int, **kw: Any) -> bool:
        def apply() -> None:
            batch = self.world.batches[batch_id]
            if batch["status"] == "running":  # guarded like the SQL: a closed batch is final
                batch.update(kw)

        self.ops.append(apply)
        self._log(f"finish:{kw['status']}")
        return True

    async def save_cursor(self, feed: FeedInfo, watermark: str, now: datetime) -> None:
        self.ops.append(lambda: setattr(self.world, "cursor", watermark))
        self._log(f"cursor:{watermark}")

    async def end_job(
        self, job_id: int, owner: str, status: str, error: str | None, now: datetime | None = None
    ) -> None:
        self.ops.append(lambda: self.world.ended.append(status))
        self._log(f"end_job:{status}")


class World:
    def __init__(self, feed: FeedInfo | None = LANDING) -> None:
        self.feed = feed
        self.cursor: str | None = None
        self.current: dict[str, tuple[bytes, bool]] = {}
        self.written: list[WriteRow] = []
        self.shadow: list[WriteRow] = []
        self.shadow_partitions: list[int] = []
        self.ensure_error: Exception | None = None  # raised by ensure_shadow_partition
        self.rejects: list[Reject] = []
        self.reject_calls: list[bool] = []  # one entry per store.reject call: its backfill flag
        self.events: list[str] = []
        self.batches: dict[int, dict[str, Any]] = {}
        self.linked: list[tuple[int, int]] = []
        self.checkpoints: dict[int, Checkpoint] = {}
        self.ended: list[str] = []
        self.next_batch = 0
        self.tx_count = 0
        self.job_status = "running"
        self.job_owner: str | None = "w1"
        self.control_request: str | None = None
        self.control_requested_by: str | None = "op"  # who asked for the pending request
        self.honoured: list[tuple[int, str, str | None]] = []  # control log 'honoured' rows
        self.dropped: list[tuple[int, str, str | None]] = []  # control log 'dropped' rows
        self.released: list[tuple[int, str]] = []  # JobStore.release calls (job_id, owner)
        self.failed_jobs: list[tuple[int, str, str | None]] = []  # JobStore.fail calls
        self.fail_refused = False  # JobStore.fail matches nothing (the lease was reclaimed)
        self.control_reads: list[int] = []  # tx number of every job_control read
        self.on_control_read: Callable[[int], None] | None = None  # hook; arg = 1-based read number
        self.write_calls = 0  # write_records calls (each is one savepoint in the runner)
        self.fc: dict[int, dict[str, Any]] = {}  # full_compare state rows
        self.seen: dict[int, set[str]] = {}  # full_compare_seen
        self.seen_added: list[list[str]] = []  # keys per fc_add_seen call
        self.swept: list[str] = []
        self.sweep_slices = 0
        self.sweep_args: list[tuple[Decimal, int]] = []  # (ratio, always_allow) per slice
        self.sweep_fail: dict[int, str] = {}  # slice number -> SQLSTATE the database guard raises
        self.candidate_slices = 0
        self.phases: list[str] = []  # fc_set_phase calls
        self.delete_batch = 1_000_000  # seen keys deleted per fc_delete_seen_batch call
        self.delete_batches = 0
        self.delete_afters: list[str | None] = []  # the ``after`` key of every delete batch
        self.fail_keys: dict[str, str] = {}  # source_key -> SQLSTATE its write fails with

    def uow(self) -> Any:
        @asynccontextmanager
        async def factory(actor: str) -> AsyncIterator[FakeStore]:
            self.tx_count += 1
            store = FakeStore(self, self.tx_count)
            try:
                yield store
            except BaseException:
                self.events.append(f"tx{store.tx}:ROLLBACK")
                raise
            for op in store.ops:
                op()

        return factory


def rec(key: str, **payload: Any) -> SourceRecord:
    return SourceRecord(key, payload or {"v": 1}, source_updated_at=NOW)


class PagedLoader(Loader):
    """Serves ``pages`` (list of record lists); the page token is the next page's index.

    ``fail_at``: fetching these page indexes raises once. ``on_fetch(index, ctx)`` is a test hook.
    Stateless like a real loader: everything comes from the context.
    """

    source_system: ClassVar[str] = "salesforce"
    entity: ClassVar[str] = "account"
    load_kind: ClassVar[str] = "delta"

    def __init__(
        self,
        pages: list[list[SourceRecord]],
        *,
        fail_at: set[int] | None = None,
        on_fetch: Callable[[int, FetchContext], None] | None = None,
    ) -> None:
        self.pages = pages
        self.fail_at = set(fail_at or ())
        self.on_fetch = on_fetch
        self.seen: list[FetchContext] = []

    async def fetch_page(self, ctx: FetchContext) -> Page:
        self.seen.append(ctx)
        index = int(ctx.page_token or 0)
        if self.on_fetch:
            self.on_fetch(index, ctx)
        if index in self.fail_at:
            self.fail_at.discard(index)
            raise RuntimeError("upstream exploded")
        last = index + 1 >= len(self.pages)
        return Page(self.pages[index], None if last else str(index + 1), f"w{index + 1}")

    @classmethod
    def parity_projection(cls, payload: dict[str, Any]) -> dict[str, Any] | None:
        return {"v": payload["v"]} if "v" in payload else None


class WindowedLoader(PagedLoader):
    """Backfill: ``pages_per_window[i]`` pages for the i-th window; token = page within the window."""

    def __init__(self, pages_per_window: int = 1, **kw: Any) -> None:
        super().__init__([], **kw)
        self.ppw = pages_per_window
        self.backfill_chunk = DAY  # type: ignore[misc]

    async def fetch_page(self, ctx: FetchContext) -> Page:
        self.seen.append(ctx)
        page = int(ctx.page_token or 0)
        if self.on_fetch:
            self.on_fetch(page, ctx)
        key = f"{ctx.window_from:%d}-{page}"
        last = page + 1 >= self.ppw
        return Page([rec(key)], None if last else str(page + 1), None)
