"""Runs a loader under the ingestion contract (spec sections 9 and 11), one page at a time.

1. Nothing loads for an unregistered feed (``landing.feed``; also enforced by the FK).
2. Every real load (scheduled, manual, backfill; and any ``lands_in = 'core'`` stream) gets a
   ``landing.load_batch`` row: 'running', then 'succeeded', 'failed' or 'stopped' with error text and
   counts, written in its OWN transactions so a failed data transaction still leaves a recorded
   failure. A backfill opens one batch per CHUNK (closed 'succeeded' in the transaction that commits
   the chunk's last page, which also opens the next one, each linked in ``ingest_job_batch`` with the
   next segment), so a long backfill never looks 'stuck' in ``v_feed_health``. Shadow and parity jobs
   load nothing, so they open no batch (a shadow 'success' would otherwise make a feed look healthy).
   The job's lease and control request are read BEFORE a batch is opened: a lost lease opens none.
3. ``lands_in = 'landing'``: hash the canonical payload and upsert ``landing.source_record_current``
   FIRST (the row locks serialise concurrent lanes; unchanged rows come back empty), then write
   ``source_record`` history only for the keys that changed. A backfill never moves current to a
   possibly older version (see ``LandingStore.write_records``).
4. Bad rows (naive timestamp, NUL in a key, unsupported type, no partition, constraint) go to
   ``landing.rejected_row``. A chunk is written in one SAVEPOINT; on a row error it is split in
   halves recursively (a savepoint per half) until single bad rows are found. Errors are classified
   by SQLSTATE: class 22 (data exceptions: a NUL or lone-surrogate escape in a payload string, an
   out-of-range value) is always the row's own, even when every row of a small chunk has it; a
   missing partition (23514 without a constraint name) is systemic even for one row; and if EVERY row
   of a chunk (of at least two) fails with the same other SQLSTATE that is systemic too. A systemic
   error fails the run NON-retryably (the same write would fail again), before any bisecting.
5. Each page's landing writes and its ``ingest_checkpoint`` commit in ONE transaction, so a crash
   resumes at the last committed page; the hash comparison is the safety net against duplicates.
   Done marker: a delta checkpoint with ``pages_done > 0`` and no ``page_token`` means the last page
   is committed; a resume goes straight to the finish step without fetching again.
6. ``source_cursor`` advances only when a live (scheduled/manual) job completes. Backfill never
   moves it. Shadow writes only ``landing.shadow_record`` (keys and hashes).
7. Per page transaction the runner reads the job's control row ONCE, before the write (the gate
   holds FOR NO KEY UPDATE on it until commit; the unit of work renews the lease just before the
   commit, when due). Pause and cancel are cooperative: the page in hand is committed, then the
   batch is closed 'stopped' (neither success nor failure; ``watermark_to`` = the checkpoint for a
   pause, NULL for a cancel), the job becomes 'paused' / 'cancelled', and a resume continues from the
   checkpoint in a NEW batch. If the request arrives while the LAST page is in flight, the run
   finishes 'succeeded' (the request is cleared when the job ends, and the control log gets a
   'dropped' row for it). The final transaction acts on a FRESH gate read, not on the stale verdict:
   a request withdrawn since (the job was resumed) closes the batch 'stopped' and releases the job
   back to 'queued' with no attempt and no log row (status 'released'); a cancel that replaced a
   pause cancels; the 'honoured' row records what was applied.
8. A lost lease (the job was reclaimed) writes nothing more: the runner's own still-running batch is
   closed 'failed' ('lease lost') with a guarded update, and the final transaction skips the batch
   close, the cursor and the job end when the lease is gone. Any exit, including cancellation and
   KeyboardInterrupt, closes the open batch 'failed' in a fresh transaction before it propagates.
9. A source that loops (the same ``next_page_token`` it was called with) or pages past
   ``settings.ingest_max_pages_per_run`` fails the run non-retryably. The page count is per
   backfill CHUNK (it restarts when the next window begins) and per full_compare PASS (it restarts
   with a restarted pass), so an 800-day backfill is not capped by its total; a full_compare over
   more than ``ingest_max_pages_per_run * page size`` keys needs the cap raised.
10. ``full_compare`` (scheduled/manual jobs only; a backfill job of such a loader is a plain backfill):
    every key the source returns, including deleted and rejected ones, is written to
    ``landing.full_compare_seen`` in the page's transaction (``seen_count`` in the state row counts
    them exactly). The last page does NOT finish the run: the sweep follows (candidates, safety ratio,
    then one slice per transaction), and pause/cancel/lost are honoured between its slices. A seen
    table that lost rows (UNLOGGED) is detected by the count and the pass restarts from page one.
11. Error text stored anywhere never carries URLs with query strings or userinfo, nor source values
    (see ``describe_error``).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
import psycopg
import structlog
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.config import get_settings
from cem.ingestion.base import FetchContext, Loader, Page, SourceRecord
from cem.ingestion.errors import (
    FeedDisabledError,
    FeedNotRegisteredError,
    IngestError,
    InvalidJobRequestError,
)
from cem.ingestion.hashing import canonical_json, hash_json, payload_hash
from cem.ingestion.registry import UnknownLoaderError
from cem.ingestion.scheduling import LIVE_KINDS, next_window
from cem.ingestion.session import SourceSession
from cem.ingestion.store import (
    ROW_ERRORS,
    Checkpoint,
    FeedInfo,
    FullCompareState,
    JobRow,
    LandingStore,
    Reject,
    UnitOfWork,
    WriteRow,
    is_systemic_write_error,
    is_utf8_encodable,
    sql_unit_of_work,
    sqlstate_of,
)
from cem.logging import error_fields

__all__ = ["FeedDisabledError", "FeedNotRegisteredError", "RunResult", "run_job", "run_loader"]

log = structlog.get_logger(__name__)

MAX_SOURCE_KEY_LENGTH = 512
MAX_ERROR_LENGTH = 500
#: Hash/serialise this many records, then let the event loop run (heartbeats, other jobs).
PREPARE_YIELD_EVERY = 100
#: An INFO progress event every this many committed pages (and on the last page).
PROGRESS_EVERY_PAGES = 100
#: ``error_code`` of a shadow run deferred because its partition's lock timed out.
ERR_SHADOW_PARTITION_BUSY = "shadow_partition_busy"


@dataclass(slots=True)
class RunResult:
    load_batch_id: int | None
    status: str  # succeeded | failed | paused | cancelled | lost
    rows_received: int
    rows_changed: int
    rows_rejected: int
    watermark_to: str | None
    error: str | None
    retryable: bool = True
    #: The run could not start for a transient reason that is not the job's fault (the shadow
    #: partition's lock timed out behind a purge): the worker requeues it with a delay and counts
    #: NO attempt. Only with ``status == 'failed'`` and ``retryable``.
    deferred: bool = False
    #: Seconds the source asked us to wait (``Retry-After`` of a 429 / 503), validated and capped at
    #: ``MAX_RETRY_AFTER_S``; ``None`` when absent or unusable. The worker waits at least this long
    #: (capped by ``ingest_retry_max_s``); no attempt accounting changes.
    retry_after_s: float | None = None
    #: Only with ``status == 'lost'``: the run's own write that ends the job (a non-retryable
    #: failure) matched nothing because the lease was reclaimed first (the worker logs it).
    write_lost: bool = False


class RunAbortedError(Exception):
    """The runner stopped a run on purpose (looping source, page cap, systemic write error).

    The message is built by the runner from counts and SQLSTATEs only, so it is safe to store.
    """

    safe_to_store = True

    def __init__(self, message: str, *, retryable: bool = True, code: str = "run_aborted") -> None:
        super().__init__(message)
        self.retryable = retryable
        self.code = code  # stable, for the ``error_code`` log field


class RunDeferredError(RunAbortedError):
    """The run could not start now and nothing is wrong with the job (``code`` says why): it is
    requeued with a delay and no attempt is counted (see ``RunResult.deferred``)."""

    def __init__(self, message: str, *, code: str) -> None:
        super().__init__(message, retryable=True, code=code)


#: HTTP statuses that may pass on their own; every other 3xx/4xx is a permanent answer.
_RETRYABLE_STATUSES = frozenset({408, 425, 429})


def _is_retryable(exc: BaseException) -> bool:
    """Whether a failed run is worth another attempt. A permanent answer is not: a redirect or a
    client error other than 408/425/429 (a revoked token, a wrong URL) and a loader's own
    configuration error fail the job at once. A 5xx, a transport error and anything unknown stay
    retryable."""
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return not (300 <= status < 500 and status not in _RETRYABLE_STATUSES)
    return bool(getattr(exc, "retryable", True))


_DELTA_SECONDS = re.compile(r"\d{1,12}(\.\d{1,6})?")

#: Largest ``Retry-After`` read from a source (a day); the worker caps it again by its own setting.
MAX_RETRY_AFTER_S = 86_400.0


def _token_digest(token: str) -> bytes:
    return hashlib.blake2b(token.encode("utf-8", "surrogatepass"), digest_size=16).digest()


def retry_after_s(exc: BaseException) -> float | None:
    """The wait a 429 / 503 asks for in ``Retry-After`` (delta-seconds or an HTTP-date), in seconds,
    capped at ``MAX_RETRY_AFTER_S``. ``None`` for any other error, a missing header, and a value that
    is garbage, NaN, infinite, zero, negative or a date in the past."""
    if not isinstance(exc, httpx.HTTPStatusError) or exc.response.status_code not in (429, 503):
        return None
    raw = exc.response.headers.get("Retry-After", "").strip()
    if not raw:
        return None
    if _DELTA_SECONDS.fullmatch(raw):
        seconds = float(raw)
    else:
        try:
            when = parsedate_to_datetime(raw)
        except (TypeError, ValueError, IndexError, OverflowError):
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        seconds = (when - datetime.now(UTC)).total_seconds()
    if not math.isfinite(seconds) or seconds <= 0:
        return None
    return min(seconds, MAX_RETRY_AFTER_S)


def _error_code(exc: BaseException) -> str | None:
    """The stable ``error_code`` of a failed run: the runner's own code, an ``IngestError``'s, else
    the SQLSTATE of a database error (``None`` lets ``error_fields`` fall back to the type name)."""
    code = getattr(exc, "code", None)
    if isinstance(exc, RunAbortedError | IngestError) and isinstance(code, str):
        return code
    return sqlstate_of(exc)


# ---- error text that is safe to store ----------------------------------------------------------


def _clean(text: object) -> str:
    return " ".join(str(text).split())


def _safe_url(url: httpx.URL) -> str:
    """scheme://host[:port]/path: no userinfo, no query string, no fragment."""
    port = f":{url.port}" if url.port else ""
    return f"{url.scheme}://{url.host}{port}{url.path}"


def _fixed_reason(exc: BaseException) -> str:
    if not isinstance(exc, Exception):
        return "run interrupted"
    if isinstance(exc, TimeoutError):
        return "timed out"
    if isinstance(exc, ValueError | TypeError | LookupError | ArithmeticError | AttributeError):
        return "invalid value in source record"
    return "unexpected error"


def describe_db_error(exc: BaseException) -> str | None:
    """The ONE value-free text of a database error (shared by the runner and the parity run), or
    None when ``exc`` is not one: the driver class and the SQLSTATE; the server's primary message
    is added only when the SQLSTATE class is not 22 (data exceptions quote the offending value),
    else the fixed text "database error". Never SQL, parameters, ``DETAIL`` or ``str(orig)``."""
    if not (isinstance(exc, DBAPIError | psycopg.Error) or getattr(exc, "orig", None) is not None):
        return None
    orig = getattr(exc, "orig", None) or exc
    diag = getattr(orig, "diag", None)
    primary = getattr(diag, "message_primary", None) if diag is not None else None
    state = sqlstate_of(exc)
    where = f" [{state}]" if state else ""
    keep = isinstance(primary, str) and bool(primary) and not (state or "").startswith("22")
    reason = _clean(primary) if keep else "database error"
    return f"{type(orig).__name__}{where}: {reason}"[:MAX_ERROR_LENGTH]


def describe_error(exc: BaseException) -> str:
    """Short, single-line error text that is safe to store and show.

    * HTTP status error: ``HTTPStatusError: <status> <method> <scheme://host/path>`` (no query
      string, no userinfo, so an ``?api_key=`` or ``user:pass@`` never reaches the database).
    * Other httpx request errors: the class and the host only.
    * Database errors: the driver class and the SQLSTATE; the server's primary message is added
      only when the SQLSTATE class is not 22 (data exceptions quote the offending value), else the
      fixed text "database error". Never SQL, bound parameters, ``DETAIL`` or ``str(orig)`` (an
      arbitrary wrapped exception, a ``ValueError`` say, can quote a value).
    * Errors the runner or the framework raise on purpose (``safe_to_store``, ``IngestError``):
      class and message.
    * Anything else (a ``ValueError`` quoting a source value, say): the class name and a fixed,
      value-free reason.
    """
    if isinstance(exc, httpx.HTTPStatusError):
        req = exc.request
        text = f"HTTPStatusError: {exc.response.status_code} {req.method} {_safe_url(req.url)}"
        return text[:MAX_ERROR_LENGTH]
    if isinstance(exc, httpx.RequestError):
        try:
            host = exc.request.url.host
        except RuntimeError:  # the request was never attached
            host = "unknown"
        return f"{type(exc).__name__}: host {host}"[:MAX_ERROR_LENGTH]
    db_text = describe_db_error(exc)
    if db_text is not None:
        return db_text
    if isinstance(exc, IngestError | UnknownLoaderError) or getattr(exc, "safe_to_store", False):
        return f"{type(exc).__name__}: {_clean(exc)}"[:MAX_ERROR_LENGTH]
    return f"{type(exc).__name__}: {_fixed_reason(exc)}"[:MAX_ERROR_LENGTH]


def _row_reason(exc: BaseException) -> str:
    """Reject reason for an error raised by ``prepare_row`` / the hashing module: those messages are
    written by us and name types and limits, never values, so they are stored as they are."""
    return f"{type(exc).__name__}: {_clean(exc)}"[:MAX_ERROR_LENGTH]


# ---- one record --------------------------------------------------------------------------------

Projection = Callable[[dict[str, Any]], dict[str, Any] | None]


def prepare_row(record: SourceRecord, projection: Projection | None = None) -> WriteRow:
    """Validate one record; raises ``ValueError``/``TypeError`` for anything to reject."""
    if not isinstance(record.source_key, str) or not record.source_key.strip():
        raise ValueError("source_key is empty or not a string")
    if len(record.source_key) > MAX_SOURCE_KEY_LENGTH:
        raise ValueError(f"source_key is longer than {MAX_SOURCE_KEY_LENGTH} characters")
    if "\x00" in record.source_key:
        raise ValueError("source_key contains a NUL character")
    if not is_utf8_encodable(record.source_key):
        raise ValueError("source_key is not valid UTF-8 text (a lone surrogate)")
    if not isinstance(record.payload, dict):
        raise TypeError("payload is not a dict")
    updated = record.source_updated_at
    if updated is not None:
        if updated.tzinfo is None or updated.utcoffset() is None:
            raise ValueError("source_updated_at is a naive datetime; convert to UTC in the loader")
        try:
            utc_updated = updated.astimezone(UTC)
        except OverflowError:  # e.g. 9999-12-31T23:59:59-05:00 is year 10000 in UTC
            raise ValueError("source_updated_at is out of range") from None
        record = replace(record, source_updated_at=utc_updated)
    payload_json = canonical_json(record.payload)  # TypeError / ValueError / NaiveDatetimeError
    proj_hash: bytes | None = None
    if projection is not None:
        try:
            projected = projection(record.payload)
        except Exception:
            raise ValueError("parity projection failed for this record") from None
        if projected is not None:
            proj_hash = payload_hash(projected)
    return WriteRow(record, payload_json, hash_json(payload_json), proj_hash)


async def prepare_rows(
    records: Sequence[SourceRecord], projection: Projection | None = None
) -> tuple[list[WriteRow], list[tuple[SourceRecord, Exception]]]:
    """``prepare_row`` over many records, yielding to the event loop every PREPARE_YIELD_EVERY."""
    valid: list[WriteRow] = []
    bad: list[tuple[SourceRecord, Exception]] = []
    for i, record in enumerate(records):
        if i and i % PREPARE_YIELD_EVERY == 0:
            await asyncio.sleep(0)
        try:
            valid.append(prepare_row(record, projection))
        except (ValueError, TypeError) as exc:
            bad.append((record, exc))
    return valid, bad


def _reject_payload(record: SourceRecord) -> str | None:
    """Best-effort JSON for ``rejected_row.payload`` (it may be the very thing that is invalid)."""
    try:
        return canonical_json(record.payload)
    except (TypeError, ValueError):
        pass
    try:
        return json.dumps(record.payload, default=str, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        return None


#: A clipped key ends with an ellipsis and this many hex digits of the SHA-256 of the FULL key.
CLIPPED_KEY_DIGEST_LENGTH = 32


def _clip_key(key: str | None) -> str | None:
    """A key as stored in ``rejected_row``: at most ``MAX_SOURCE_KEY_LENGTH`` characters. An overlong
    key is itself a reason to reject, and the row must not carry it whole. What is cut is replaced by
    an ellipsis and a short digest of the whole key, so two overlong keys that share a prefix stay two
    keys (the open-reject rule merges rows of the same key and reason: a clip that made them equal
    would hide one reject). A key that cannot be UTF-8 encoded (a lone surrogate) is digested too,
    never raises; ``LandingStore.reject`` then stores a key it cannot hold as NULL."""
    if isinstance(key, str) and len(key) > MAX_SOURCE_KEY_LENGTH:
        digest = hashlib.sha256(key.encode("utf-8", "surrogatepass")).hexdigest()
        tail = "…#" + digest[:CLIPPED_KEY_DIGEST_LENGTH]
        return key[: MAX_SOURCE_KEY_LENGTH - len(tail)] + tail
    return key


def _key_of(record: SourceRecord) -> str | None:
    key = record.source_key
    return _clip_key(key) if isinstance(key, str) and key else None


# ---- writing a chunk: bisection ----------------------------------------------------------------

Writer = Callable[[Sequence[WriteRow]], Awaitable[int]]


async def _write_bisect(
    store: LandingStore,
    rows: Sequence[WriteRow],
    writer: Writer,
    *,
    missing_partition_is_systemic: bool = True,
) -> tuple[int, list[Reject]]:
    """Write ``rows`` in one SAVEPOINT; on a row error split in halves and recurse (a savepoint per
    half), so k bad rows cost O(k log n) savepoints, not n. A single failing row is rejected.

    The first attempt (the whole chunk) is also the probe for a systemic refusal: a missing
    partition aborts the run at once, before any bisecting, but only for a writer whose partition
    key is the same for the whole chunk (``missing_partition_is_systemic``: the landing writer's
    ``received_at``). The core writer routes each row by its own timestamp, so a row that finds no
    partition is that row's own value and is bisected and rejected like any other. A ``UnicodeEncodeError`` raised by the
    driver while dumping a value (a lone surrogate) is the row's own error like a ``DataError``."""
    if not rows:
        return 0, []
    try:
        async with store.savepoint():
            return await writer(rows), []
    except (*ROW_ERRORS, UnicodeEncodeError) as exc:
        if missing_partition_is_systemic and is_systemic_write_error(exc):
            raise RunAbortedError(
                f"the database refused the write for a reason that is not the row's "
                f"(systemic): {describe_error(exc)}",
                retryable=False,
                code="systemic_write_error",
            ) from exc
        if len(rows) == 1:
            row = rows[0]
            return 0, [Reject(_key_of(row.record), describe_error(exc), _reject_payload(row.record), sqlstate_of(exc))]  # fmt: skip
    mid = len(rows) // 2
    c1, r1 = await _write_bisect(
        store, rows[:mid], writer, missing_partition_is_systemic=missing_partition_is_systemic
    )
    c2, r2 = await _write_bisect(
        store, rows[mid:], writer, missing_partition_is_systemic=missing_partition_is_systemic
    )
    return c1 + c2, r1 + r2


async def _process_chunk(
    store: LandingStore,
    loader: Loader,
    feed: FeedInfo,
    batch_id: int,
    chunk: Sequence[SourceRecord],
    *,
    backfill: bool,
) -> tuple[int, list[Reject]]:
    """Validate and write one chunk. Returns (changed, rejects): the caller records a page's rejects
    in ONE ``store.reject`` call (the lock order that keeps two jobs from deadlocking)."""
    valid, bad = await prepare_rows(chunk)
    rejects = [Reject(_key_of(r), _row_reason(e), _reject_payload(r)) for r, e in bad]
    now = datetime.now(UTC)

    async def landing_writer(rows: Sequence[WriteRow]) -> int:
        return await store.write_records(feed, batch_id, rows, now, backfill=backfill)

    async def core_writer(rows: Sequence[WriteRow]) -> int:
        # High-volume stream: skips landing, the loader writes core itself.
        return await store.write_core(loader, rows)

    is_landing = feed.lands_in == "landing"
    changed, row_rejects = await _write_bisect(
        store,
        valid,
        landing_writer if is_landing else core_writer,
        missing_partition_is_systemic=is_landing,
    )
    if len(valid) >= 2 and len(row_rejects) == len(valid):
        states = {r.sqlstate for r in row_rejects}
        # Class 22 is always the row's own value (a payload full of NULs is a bad payload, not a
        # broken database); any other SQLSTATE shared by every row points at the write itself.
        if len(states) == 1 and None not in states and not str(next(iter(states))).startswith("22"):
            raise RunAbortedError(
                f"every one of {len(valid)} rows in a chunk failed with SQLSTATE {states.pop()} "
                f"(systemic, not bad rows): {row_rejects[0].reason}",
                retryable=False,
                code="systemic_write_error",
            )
    rejects.extend(row_rejects)
    return changed, rejects


async def _write_page(
    store: LandingStore,
    loader: Loader,
    kind: str,
    feed: FeedInfo,
    batch_id: int | None,
    job: JobRow | None,
    page: Page,
    batch_size: int,
) -> tuple[int, int]:
    records = page.records
    if kind == "shadow":
        assert job is not None  # noqa: S101
        valid, bad = await prepare_rows(records, loader.parity_projection)
        # shadow writes nothing but keys and hashes; rejects are only counted
        return await store.write_shadow(job.job_id, valid), len(bad) + len(page.rejects)
    assert batch_id is not None  # noqa: S101
    changed = 0
    rejects: list[Reject] = []
    for i in range(0, len(records), batch_size):
        c, r = await _process_chunk(
            store, loader, feed, batch_id, records[i : i + batch_size], backfill=kind == "backfill"
        )
        changed += c
        rejects.extend(r)
    rejects.extend(Reject(_clip_key(r.source_key), r.reason, None) for r in page.rejects)
    if rejects:  # one call for the whole page, after every chunk (same transaction)
        await store.reject(feed, batch_id, rejects, backfill=kind == "backfill")
    return changed, len(rejects)


# ---- control -----------------------------------------------------------------------------------


def control_verdict(
    status: str, lease_owner: str | None, owner: str | None, control_request: str | None
) -> str:
    """'continue' | 'pause' | 'cancel' | 'lost' from the job row, read between pages (pure)."""
    if status != "running" or (owner is not None and lease_owner != owner):
        return "lost"  # reclaimed after a lease expiry, or ended from outside
    if control_request == "cancel":
        return "cancel"
    if control_request == "pause":
        return "pause"
    return "continue"


async def _gate(
    store: LandingStore, job_id: int, owner: str | None
) -> tuple[str, str | None, str | None]:
    """(verdict, requested_by, request): the control verdict, who asked for the pending request and
    what it asks for (None when there is none)."""
    gate = await store.job_gate(job_id, owner)
    verdict = control_verdict(gate.status, gate.lease_owner, owner, gate.control_request)
    return verdict, gate.requested_by, gate.control_request


async def _verdict(store: LandingStore, job_id: int, owner: str | None) -> str:
    return (await _gate(store, job_id, owner))[0]


@dataclass(slots=True)
class _Counts:
    """Totals of the run, and of the batch that is open now (a backfill has one batch per chunk)."""

    received: int = 0
    changed: int = 0
    rejected: int = 0
    b_received: int = 0
    b_changed: int = 0
    b_rejected: int = 0

    def add(self, received: int, changed: int, rejected: int) -> None:
        self.received += received
        self.changed += changed
        self.rejected += rejected
        self.b_received += received
        self.b_changed += changed
        self.b_rejected += rejected

    def new_batch(self) -> None:
        self.b_received = self.b_changed = self.b_rejected = 0


async def _close_failed(
    uow: UnitOfWork,
    actor: str,
    batch_id: int | None,
    counts: _Counts,
    error: str,
    status: str = "failed",
) -> None:
    """Close our own still-running batch (``failed``; ``stopped`` for a shutdown or cancel, which
    is not a failure of the feed) in a fresh transaction (guarded update)."""
    if batch_id is None:
        return
    async with uow(actor) as store:
        await store.finish_batch(
            batch_id,
            status=status,
            received=counts.b_received,
            changed=counts.b_changed,
            rejected=counts.b_rejected,
            watermark_to=None,
            error=error,
        )


def _seen_keys(page: Page) -> list[str]:
    """Every key the source returned on this page (deleted and rejected ones too): a key that is
    present in the source must never be swept, whatever became of its record."""
    keys = [r.source_key for r in page.records] + [r.source_key for r in page.rejects]
    return [
        k
        for k in keys
        if isinstance(k, str)
        and k.strip()  # an empty key is never stored (and is the pass's sentinel)
        and len(k) <= MAX_SOURCE_KEY_LENGTH  # too long for the seen table's key; never lands either
        and "\x00" not in k
        and is_utf8_encodable(k)  # a lone surrogate cannot be sent to the database
    ]


def _ratio_message(
    live: int, missing: int, seen: int, ratio: Decimal, always_allow: int
) -> str | None:
    """Why the pass must not mark ``missing`` of ``live`` keys, or None. Same rule as
    ``landing.full_compare_sweep`` (which re-checks it on every slice): an empty listing over a live
    feed is refused; otherwise more than ``always_allow`` keys AND above the ratio is refused."""
    if seen == 0:
        return f"full_compare saw no records from the source but {live} live records exist; nothing was marked"
    if missing > always_allow and Decimal(missing) > ratio * live:
        return (
            f"full_compare would mark {missing} of {live} live records deleted "
            f"({100 * missing / live:.1f}%), above the limit of {float(ratio) * 100:g}%; "
            "nothing was marked"
        )
    return None


async def _fc_restart(
    uow: UnitOfWork, actor: str, job: JobRow, owner: str | None, blog: Any, **why: object
) -> str:
    """Start a full_compare pass over: delete its seen keys in key batches, one transaction each (a
    restart never holds one long delete under the job's row lock), then reset the checkpoint and
    state in a last one. The sentinel goes first, so a restart interrupted half way is seen as lost
    again and resumed. Returns 'restart' | 'pause' | 'cancel' | 'lost' (a request is honoured between
    the transactions; the pass is then reset when the job resumes)."""
    batches = 0
    after: str | None = None  # keyset: each batch resumes after the last key the previous deleted
    while True:
        async with uow(actor) as store:
            verdict = await _verdict(store, job.job_id, owner)
            if verdict != "continue":
                return verdict
            after = await store.fc_delete_seen_batch(job.job_id, after)
            more = after is not None
            if not more:
                await store.fc_reset(job.job_id)
        batches += 1
        if not more:
            blog.warning("full_compare_restarted", delete_batches=batches, **why)
            return "restart"


async def _fc_tail(
    uow: UnitOfWork,
    actor: str,
    job: JobRow,
    owner: str | None,
    feed: FeedInfo,
    batch_id: int | None,
    counts: _Counts,
    blog: Any,
    *,
    allow_restart: bool,
) -> str:
    """After the last page of a full_compare run: the sweep-start count (key-range slices) and the
    safety check, then the sweep, one transaction per step. Returns 'continue' (swept, ready to
    finish), 'pause' | 'cancel' | 'lost' (honoured between steps; nothing of the next step is
    written) or 'restart' (the seen keys were lost: the pass is reset, the caller pages again from
    the start).

    A refused pass (empty listing, or too large a share) keeps phase 'paging' with its counts stored:
    the phase 'sweep' is committed only for a pass that is cleared to sweep. The database re-checks
    on every slice and raises SQLSTATE CF001 (seen keys lost: restart), CF002 (refused) or CF003
    (not in phase 'sweep'). The last slice finishes the run without a further control read."""
    settings = get_settings()
    assert batch_id is not None  # noqa: S101
    ratio = Decimal(str(settings.ingest_full_compare_max_delete_ratio))
    allow = settings.ingest_full_compare_always_allow
    step = settings.ingest_full_compare_sweep_batch
    slices = marked_total = 0  # this call's sweep progress (a resume after a pause starts again)
    while True:
        refusal: str | None = None
        seen_lost = None  # where the seen keys were found missing
        try:
            async with uow(actor) as store:
                verdict = await _verdict(store, job.job_id, owner)
                if verdict != "continue":
                    return verdict
                state: FullCompareState = await store.fc_state(job.job_id)
                if state.phase == "done":
                    return "continue"
                if not await store.fc_seen_intact(state):
                    seen_lost = "sweep_start" if state.phase == "paging" else "sweep"
                elif state.phase == "paging":
                    live, missing, finished = await store.fc_candidates_step(feed, state, step)
                    if finished:
                        blog.info("full_compare_candidates", live=live, candidates=missing)
                        if missing == 0:
                            await store.fc_set_phase(job.job_id, "done", live, missing)
                            return "continue"
                        refusal = _ratio_message(live, missing, state.seen_count, ratio, allow)
                        if refusal is None:
                            await store.fc_set_phase(job.job_id, "sweep", live, missing)
                else:
                    marked, last_key = await store.fc_sweep_slice(
                        feed, state, batch_id, step, ratio, allow
                    )
                    counts.add(0, marked, 0)
                    slices += 1
                    marked_total += marked
                    blog.debug("full_compare_slice", marked=marked, finished=last_key is None)
                    if last_key is None or slices % PROGRESS_EVERY_PAGES == 0:
                        blog.info(
                            "full_compare_progress", slices=slices, marked=marked_total,
                            finished=last_key is None,
                        )  # fmt: skip
                    if last_key is None:
                        return "continue"  # rule 7: the last step finishes without a new verdict
        except Exception as exc:
            code = sqlstate_of(exc)
            if code == "CF001":
                seen_lost = "sweep_slice"
            elif code == "CF002":
                raise RunAbortedError(
                    f"full_compare sweep refused by the database (SQLSTATE {code}: {describe_error(exc)}); "
                    "nothing further was marked",
                    retryable=False,
                    code="full_compare_refused",
                ) from exc
            elif code == "CF003":
                raise RunAbortedError(
                    f"full_compare sweep state is not in its sweep phase (SQLSTATE {code}: {describe_error(exc)})",
                    retryable=False,
                    code="full_compare_state",
                ) from exc
            else:
                raise
        if seen_lost is not None:
            if not allow_restart:
                raise RunAbortedError(
                    "full_compare seen keys were lost again", code="full_compare_seen_lost"
                )
            return await _fc_restart(
                uow, actor, job, owner, blog, reason="seen keys lost", where=seen_lost
            )
        if refusal is not None:
            raise RunAbortedError(refusal, retryable=False, code="full_compare_refused")


async def run_job(
    loader: Loader,
    job: JobRow | None,
    unit_of_work: UnitOfWork,
    session: SourceSession,
    *,
    batch_size: int = 500,
    max_pages: int | None = None,
) -> RunResult:
    """Run one job (or, with ``job=None``, a direct run with an in-memory checkpoint).

    ``max_pages``: most pages one run may fetch (default ``settings.ingest_max_pages_per_run``).

    ``unit_of_work``: a gated lease (``store.job_control`` with an owner) is renewed only when the
    unit ends through ``store.renew_gated_lease`` (``sql_unit_of_work`` does); a custom unit must too.
    """
    uow = unit_of_work
    t0 = time.monotonic()
    kind = job.kind if job else "manual"
    owner = job.lease_owner if job else None
    actor = f"loader:{loader.source_system}.{loader.entity}"
    if max_pages is None:
        max_pages = get_settings().ingest_max_pages_per_run
    blog = log.bind(
        source_system=loader.source_system, entity=loader.entity, kind=kind,
        job_id=job.job_id if job else None,
    )  # fmt: skip
    attempt = (job.attempts + 1) if job else 1  # this run; claiming costs no attempt

    def took() -> int:
        return round((time.monotonic() - t0) * 1000)

    is_backfill = kind == "backfill"
    fc = loader.load_kind == "full_compare" and kind in LIVE_KINDS
    if loader.load_kind == "full_compare" and job is None:
        raise InvalidJobRequestError("full_compare needs a job: use `cem ingest start`")
    lost = RunResult(None, "lost", 0, 0, 0, None, None, False)

    needs_restart = False
    restarted_in_run = False  # a pass restart happened in this run (the run-start one counts)
    async with uow(actor) as store:
        feed = await store.find_feed(loader.source_system, loader.entity)
        if feed is None:
            raise FeedNotRegisteredError(
                f"no landing.feed row for {loader.source_system}/{loader.entity}; register it first"
            )
        if not feed.is_enabled or feed.retired_at is not None:
            raise FeedDisabledError(
                f"feed {loader.source_system}/{loader.entity} is off or retired"
            )
        if is_backfill and (job is None or job.window_from is None or job.window_to is None):
            raise ValueError("backfill needs a window")
        if fc and feed.lands_in != "landing":
            # The sweep marks landing.source_record_current; a core stream has none to compare.
            raise InvalidJobRequestError(
                f"full_compare needs a lands_in = 'landing' feed; "
                f"{loader.source_system}/{loader.entity} lands in {feed.lands_in!r}"
            )
        cp = await store.load_checkpoint(job.job_id) if job else Checkpoint()
        cursor = await store.get_watermark(feed)
        # The job row is read BEFORE a batch is opened: a lost lease must not leave a running batch.
        verdict = await _verdict(store, job.job_id, owner) if job else "continue"
        if verdict == "lost":
            blog.warning("load_lost", outcome="cancelled", reason="lease_lost", load_batch_id=None,
                         duration_ms=took(), attempt=attempt)  # fmt: skip
            return lost
        fc_phase = "paging"
        if fc:
            assert job is not None  # noqa: S101
            if cp.pages_done > 0 and await store.fc_get(job.job_id) is None:
                # The loader was switched to full_compare after pages were loaded as a delta: that
                # checkpoint says nothing about a full listing, so page from the start.
                # Persisted whatever the verdict: fc_begin (below) creates the state row, and a
                # stale delta checkpoint left next to it would be kept by the next resume.
                cp = Checkpoint()
                await store.save_checkpoint(job.job_id, cp)
        # Done marker: pages were committed and the last one had no next token (delta/shadow only).
        done = not is_backfill and cp.pages_done > 0 and cp.page_token is None
        if fc:
            assert job is not None  # noqa: S101
            fc_state = await store.fc_begin(job.job_id)
            fc_phase = fc_state.phase
            if fc_phase == "done":
                done = True  # swept already: finish despite a request, like any completed run
            elif verdict == "continue" and not await store.fc_seen_intact(fc_state):
                needs_restart = True  # the seen keys were lost: the pass restarts (below)
        if done and (not fc or fc_phase == "done"):
            verdict = "continue"  # nothing left to fetch: finish as succeeded despite a request
        batch_id: int | None = None
        if kind != "shadow" and verdict == "continue" and not needs_restart:
            load_kind = "backfill" if is_backfill else loader.load_kind
            batch_id = await store.start_batch(feed, load_kind)
            if job:
                await store.link_batch(job.job_id, batch_id)
    if needs_restart:
        assert job is not None  # noqa: S101
        # Seen keys are deleted in batches across transactions, so this is outside the first one.
        restarted = await _fc_restart(
            uow, actor, job, owner, blog, reason="seen keys lost", where="run_start"
        )
        if restarted == "restart":
            cp, done, fc_phase = Checkpoint(), False, "paging"
            restarted_in_run = True  # a second restart in this run is refused (_fc_tail)
            async with uow(actor) as store:
                verdict = await _verdict(store, job.job_id, owner)
                if verdict == "continue":
                    batch_id = await store.start_batch(feed, loader.load_kind)
                    await store.link_batch(job.job_id, batch_id)
        else:
            verdict = restarted
        if verdict == "lost":
            blog.warning("load_lost", outcome="cancelled", reason="lease_lost", load_batch_id=None,
                         duration_ms=took(), attempt=attempt)  # fmt: skip
            return lost
    # The 'running' batch row is committed here, before any data moves.
    blog = blog.bind(load_batch_id=batch_id)
    blog.info("load_started", lands_in=feed.lands_in, resumed=cp.pages_done > 0, attempt=attempt)

    # A full_compare pass lists the whole source: it never starts from the cursor or an override.
    start_wm = job.start_watermark if job and job.start_watermark is not None else None
    if start_wm is None and kind in LIVE_KINDS:
        start_wm = cursor
    if fc:
        start_wm = None

    counts = _Counts()
    pages_run = 0
    tokens_seen: set[bytes] = (
        set()
    )  # 16-byte digests, not the tokens; cleared with pages_run: per backfill chunk and per pass
    tail_done = not fc or fc_phase == "done"  # the full_compare sweep has nothing left to do
    try:
        if kind == "shadow" and job is not None and verdict == "continue" and not done:
            # The job's shadow_record partition, in its own short transaction before the first page
            # (DDL stays out of the page transactions). Idempotent: a resumed run finds it. Inside
            # the try so that its failure is a RunResult like any other, never an escape from
            # run_job. A lock timeout (55P03: a purge's DETACH ... CONCURRENTLY holds the parent
            # while it waits for old snapshots, which has no time limit) says nothing about this
            # job: it is a deferral, requeued with a delay and without counting an attempt.
            try:
                async with uow(actor) as store:
                    await store.ensure_shadow_partition(job.job_id)
            except DBAPIError as exc:
                if sqlstate_of(exc) == "55P03":
                    raise RunDeferredError(
                        "the shadow partition is busy (lock timeout); the run is deferred",
                        code=ERR_SHADOW_PARTITION_BUSY,
                    ) from exc
                raise
        while verdict == "continue" and not (done and tail_done):
            if done:
                # full_compare: every page is in; candidates, safety check, sweep (see _fc_tail).
                assert job is not None  # noqa: S101
                tail = await _fc_tail(
                    uow,
                    actor,
                    job,
                    owner,
                    feed,
                    batch_id,
                    counts,
                    blog,
                    allow_restart=not restarted_in_run,
                )
                if tail == "restart":
                    restarted_in_run = True
                    cp, done, pages_run = Checkpoint(), False, 0
                    tokens_seen.clear()
                    # The abandoned pass's counts stay on its own segment (closed 'stopped'); the
                    # new pass counts in a fresh one.
                    async with uow(actor) as store:
                        verdict = await _verdict(store, job.job_id, owner)
                        if verdict == "continue" and batch_id is not None:
                            await store.finish_batch(
                                batch_id,
                                status="stopped",
                                received=counts.b_received,
                                changed=counts.b_changed,
                                rejected=counts.b_rejected,
                                watermark_to=None,
                                error=None,
                            )
                            batch_id = await store.start_batch(feed, loader.load_kind)
                            await store.link_batch(job.job_id, batch_id)
                            counts.new_batch()
                            blog = blog.bind(load_batch_id=batch_id)
                    continue
                verdict = tail
                tail_done = verdict == "continue"
                continue
            w_from = w_to = None
            if is_backfill:
                assert job is not None and job.window_from and job.window_to  # noqa: S101
                window = next_window(
                    job.window_from, job.window_to, cp.window_cursor, loader.backfill_chunk
                )
                if window is None:
                    break
                w_from, w_to = window
            if pages_run >= max_pages:
                raise RunAbortedError(
                    f"run stopped after {pages_run} pages in one backfill chunk or full_compare "
                    "pass (ingest_max_pages_per_run); the source may be looping",
                    retryable=False,
                    code="page_cap",
                )
            ctx = FetchContext(
                watermark=start_wm,
                progress_watermark=cp.watermark,
                page_token=cp.page_token,
                window_from=w_from,
                window_to=w_to,
                job_kind=kind,
                session=session,
            )
            page = await loader.fetch_page(ctx)
            pages_run += 1
            last_page = page.next_page_token is None
            next_digest = (
                None if page.next_page_token is None else _token_digest(page.next_page_token)
            )
            if not last_page and (
                page.next_page_token == ctx.page_token or next_digest in tokens_seen
            ):
                raise RunAbortedError(
                    "the source returned the same next_page_token it was called with, or an earlier "
                    "one of this chunk or pass (a paging loop)",
                    retryable=False,
                    code="paging_loop",
                )
            if next_digest is not None:
                # A bounded set (the page cap bounds it) of digests of this chunk's or pass's
                # tokens: it catches a cycle of any length, not only a token that repeats at once,
                # and 100,000 opaque 2 KB tokens cost megabytes, not hundreds.
                tokens_seen.add(next_digest)
            n_rows = len(page.records) + len(page.rejects)
            new_cp = Checkpoint(
                page_token=page.next_page_token,
                watermark=page.watermark if page.watermark is not None else cp.watermark,
                window_cursor=(w_to if last_page else w_from) if is_backfill else None,
                pages_done=cp.pages_done + 1,
                rows_done=cp.rows_done + n_rows,
            )
            more_chunks = bool(
                is_backfill
                and last_page
                and job is not None
                and job.window_to is not None
                and w_to is not None
                and w_to < job.window_to
            )
            end_of_work = last_page and not more_chunks
            next_batch: int | None = None
            async with uow(actor) as store:
                # ONE control read per page transaction, before the write. job_control is the gate
                # (FOR NO KEY UPDATE, owner/status-fenced): a lease reclaimed while the page was
                # fetched gives no row (lost) and so no write; while this transaction holds the row,
                # a reclaim skips it (SKIP LOCKED) and a control request gives up ('busy; retry').
                verdict = await _verdict(store, job.job_id, owner) if job else "continue"
                if verdict != "lost":
                    page_changed, page_rejected = await _write_page(
                        store, loader, kind, feed, batch_id, job, page, batch_size
                    )
                    if fc:
                        assert job is not None  # noqa: S101
                        await store.fc_add_seen(
                            job.job_id, _seen_keys(page), first_page=new_cp.pages_done == 1
                        )
                    if job:
                        await store.save_checkpoint(job.job_id, new_cp)
                    if more_chunks and verdict == "continue" and batch_id is not None:
                        # Chunk done: close its batch and open the next, in the page's transaction.
                        await store.finish_batch(
                            batch_id,
                            status="succeeded",
                            received=counts.b_received + n_rows,
                            changed=counts.b_changed + page_changed,
                            rejected=counts.b_rejected + page_rejected,
                            watermark_to=new_cp.watermark,
                            error=None,
                        )
                        next_batch = await store.start_batch(feed, "backfill")
                        if job:
                            await store.link_batch(job.job_id, next_batch)
            if verdict == "lost":
                break  # nothing of this page was written; the new owner resumes from the checkpoint
            cp = new_cp
            counts.add(n_rows, page_changed, page_rejected)
            if next_batch is not None:
                batch_id = next_batch
                counts.new_batch()
                blog = blog.bind(load_batch_id=batch_id)
            fields = {
                "page": cp.pages_done, "rows": n_rows, "rows_changed": page_changed,
                "rows_rejected": page_rejected, "last_page": last_page,
            }  # fmt: skip
            blog.debug("page_committed", **fields)
            if more_chunks:
                pages_run = 0  # the page cap is per chunk: the next window starts counting again
                tokens_seen.clear()
            if end_of_work or cp.pages_done % PROGRESS_EVERY_PAGES == 0:
                blog.info(
                    "load_progress", pages=cp.pages_done, rows_received=counts.received,
                    rows_changed=counts.changed, rows_rejected=counts.rejected,
                    duration_ms=took(),
                )  # fmt: skip
            if end_of_work:
                # The last page is in: finish 'succeeded' even if a pause/cancel was requested.
                # (full_compare: the sweep still follows and honours the request between slices.)
                if not fc:
                    verdict = "continue"
                done = True
        watermark_to = cp.watermark

        if verdict == "lost":
            blog.warning("load_lost", outcome="cancelled", reason="lease_lost",
                         rows_received=counts.received, duration_ms=took(), attempt=attempt)  # fmt: skip
            await _close_failed(uow, actor, batch_id, counts, "lease lost")
            return RunResult(
                batch_id,
                "lost",
                counts.received,
                counts.changed,
                counts.rejected,
                None,
                None,
                False,
            )

        stopped = verdict in ("pause", "cancel")
        status = "succeeded"
        async with uow(actor) as store:
            # Read the job first: when the lease is gone the batch close, the cursor and the job end
            # are not ours to write. This FRESH gate (not the verdict read at the last page, which
            # can be stale by now) decides what the run does with a stop.
            final, requested_by, request = (
                await _gate(store, job.job_id, owner) if job else ("continue", None, None)
            )
            if final == "lost":
                if batch_id is not None:
                    await store.finish_batch(
                        batch_id,
                        status="failed",
                        received=counts.b_received,
                        changed=counts.b_changed,
                        rejected=counts.b_rejected,
                        watermark_to=None,
                        error="lease lost",
                    )
            else:
                # A run that completed ends 'succeeded' whatever is pending. A run that stopped acts
                # on the fresh gate: cancel / pause as asked NOW, or (the request was withdrawn since)
                # a release back to 'queued'.
                act = final if stopped else "continue"
                released = stopped and act == "continue"
                if stopped:
                    status = {"pause": "paused", "cancel": "cancelled"}.get(act, "released")
                if batch_id is not None:
                    await store.finish_batch(
                        batch_id,
                        status="stopped" if stopped else "succeeded",
                        received=counts.b_received,
                        changed=counts.b_changed,
                        rejected=counts.b_rejected,
                        watermark_to=None if act == "cancel" else watermark_to,
                        error=None,
                    )
                if not stopped and kind in LIVE_KINDS and watermark_to is not None:
                    await store.save_cursor(feed, watermark_to)
                if job and owner:
                    if released:
                        await store.release_job(job.job_id, owner)  # no attempt, no honoured row
                    else:
                        if stopped:
                            # The pending request is applied here: log it before end_job clears it.
                            await store.record_honoured(job.job_id, act, requested_by)
                        elif request is not None:
                            # The run finished first: the request never took effect.
                            await store.record_dropped(job.job_id, request, requested_by)
                        await store.end_job(job.job_id, owner, status, None)
        if final == "lost":
            blog.warning("load_lost", outcome="cancelled", reason="lease_lost",
                         rows_received=counts.received, duration_ms=took(), attempt=attempt)  # fmt: skip
            return RunResult(
                batch_id,
                "lost",
                counts.received,
                counts.changed,
                counts.rejected,
                None,
                None,
                False,
            )
    except Exception as exc:
        # A CancelledError arriving while this handler awaits (the close below, or fail_job) is not
        # caught by the BaseException clause that follows (it handles the try body only): the batch
        # may stay 'running' and a non-retryable job is not failed. That is deliberate and covered
        # by the worker: a cancelled job is released through JobStore.release_after_cancel (no
        # attempt; it closes every still-running batch of the job 'stopped'), and a failed run that
        # the worker requeues or fails closes them 'failed' (JobStore.requeue / fail), so no batch
        # stays 'running'; the job is simply re-run (and re-fails the same way) on the next claim.
        error = describe_error(exc)
        retryable = _is_retryable(exc)
        deferred = isinstance(exc, RunDeferredError)
        if deferred:
            # Not a failure: the shadow partition's lock timed out behind a purge; the worker
            # requeues the job with a delay and no attempt.
            blog.warning(
                "load_deferred", outcome="cancelled", retryable=retryable,
                rows_received=counts.received, duration_ms=took(), attempt=attempt,
                **error_fields(exc, error_code=_error_code(exc)),
            )  # fmt: skip
        else:
            blog.error(
                "load_failed", outcome="failure", retryable=retryable,
                rows_received=counts.received, duration_ms=took(), attempt=attempt,
                **error_fields(exc, error_code=_error_code(exc)), exc_info=exc,
            )  # fmt: skip
        # Own transaction: the data transaction above is already rolled back.
        await _close_failed(uow, actor, batch_id, counts, error)
        if not retryable and job is not None and owner:
            # Non-retryable: the job ends 'failed' now (JobStore.fail: guarded by the lease, and it
            # counts the attempt), instead of waiting for its lease to expire and being reclaimed
            # into the same failure.
            async with uow(actor) as store:
                ended = await store.fail_job(job.job_id, owner, error)
            if not ended:
                # The lease was reclaimed first: the job is another worker's now.
                return RunResult(batch_id, "lost", counts.received, counts.changed,
                                 counts.rejected, None, None, False, write_lost=True)  # fmt: skip
        return RunResult(
            batch_id, "failed", counts.received, counts.changed, counts.rejected, None, error,
            retryable=retryable, deferred=deferred, retry_after_s=retry_after_s(exc),
        )  # fmt: skip
    except (
        BaseException
    ) as exc:  # cancellation, KeyboardInterrupt, SystemExit: close the batch, re-raise
        if isinstance(exc, asyncio.CancelledError):
            # A shutdown (or a lost lease the worker acted on) stops the run on purpose: not an error.
            blog.info("load_interrupted", outcome="cancelled", reason="cancelled",
                      rows_received=counts.received, duration_ms=took(), attempt=attempt)  # fmt: skip
        else:
            blog.error(
                "load_interrupted", outcome="failure", duration_ms=took(), attempt=attempt,
                **error_fields(exc, error_code=_error_code(exc)), exc_info=exc,
            )  # fmt: skip
        try:
            cancelled = isinstance(exc, asyncio.CancelledError)
            await _close_failed(
                uow,
                actor,
                batch_id,
                counts,
                "run cancelled" if cancelled else describe_error(exc),
                status="stopped" if cancelled else "failed",
            )
        except Exception as close_exc:
            blog.error(
                "batch_close_failed",
                **error_fields(close_exc, error_code=_error_code(close_exc)),
                exc_info=close_exc,
            )
        raise

    blog.info(
        "load_finished", outcome="success" if status == "succeeded" else "cancelled",
        job_status=status, duration_ms=took(), attempt=attempt, rows_received=counts.received,
        rows_changed=counts.changed, rows_rejected=counts.rejected,
        watermark_moved=watermark_to is not None,
    )  # fmt: skip
    return RunResult(
        batch_id, status, counts.received, counts.changed, counts.rejected, watermark_to, None
    )


async def run_loader(
    loader: Loader,
    engine: AsyncEngine | None = None,
    *,
    session: SourceSession,
    batch_size: int = 500,
    unit_of_work: UnitOfWork | None = None,
) -> RunResult:
    """Direct run without a job row: in-memory checkpoint, no pause/resume. Test-only now: ``cem ingest run``
    runs as a job (``service.run_manual_job``)."""
    if unit_of_work is None:
        if engine is None:
            raise ValueError("run_loader needs an engine or a unit_of_work")
        unit_of_work = sql_unit_of_work(engine)
    return await run_job(loader, None, unit_of_work, session, batch_size=batch_size)
