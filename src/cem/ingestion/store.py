"""All landing-layer SQL for the runner, behind one small class that tests can fake."""

from __future__ import annotations

import hashlib
import time
import weakref
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, NamedTuple

from sqlalchemy import text
from sqlalchemy.exc import DataError, DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from cem.config import get_settings
from cem.db.transaction import transaction
from cem.ingestion.base import Loader, SourceRecord

#: Errors a single bad row can cause (bad value, missing partition, constraint). Anything else
#: (connection loss, bad SQL, UTC-guard refusal) is not the row's fault and fails the batch.
ROW_ERRORS = (IntegrityError, DataError)


def is_systemic_write_error(exc: BaseException) -> bool:
    """True for a database refusal that is not about the row's own value, so that bisecting the
    chunk cannot help and the run must stop: a row that finds no partition (SQLSTATE 23514 raised
    by partition routing, which carries no constraint name, unlike a CHECK constraint of the
    table). ``received_at`` is one value for the whole chunk, so one such row means all of them
    (the landing writer only: the core writer routes each row by its own timestamp, see the runner).
    Class 22 (data exceptions: NUL, an invalid escape, a value out of range) is the opposite: always
    the row's own value, even when every row of a small chunk has it."""
    if sqlstate_of(exc) != "23514":
        return False
    orig = getattr(exc, "orig", None) or exc
    return not getattr(getattr(orig, "diag", None), "constraint_name", None)


def utf8_safe(text_value: str) -> str:
    """``text_value`` without NUL and without lone surrogates (what a text column cannot hold and
    psycopg cannot encode): both are replaced, so a reason or key can always be stored."""
    return text_value.replace("\x00", "").encode("utf-8", "replace").decode("utf-8")


def is_utf8_encodable(text_value: str) -> bool:
    """False for a string with a lone surrogate (it cannot be sent to the database as UTF-8)."""
    try:
        text_value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def sqlstate_of(exc: BaseException) -> str | None:
    """The five-character SQLSTATE of a driver error (or of the error a SQLAlchemy one wraps)."""
    orig = getattr(exc, "orig", None) or exc
    state = getattr(orig, "sqlstate", None) or getattr(
        getattr(orig, "diag", None), "sqlstate", None
    )
    return str(state) if state else None


_FIND_FEED = text(
    "SELECT f.feed_id, ss.source_system_id, f.entity, f.lands_in, f.is_enabled, f.retired_at "
    "FROM landing.feed f JOIN core.source_system ss USING (source_system_id) "
    "WHERE ss.code = :code AND f.entity = :entity"
)
# started_at and finished_at both come from the database clock (clock_timestamp(), never now() or a
# Python timestamp): load_batch_check1 requires finished_at >= started_at, and a
# long transaction's now() can precede a start another transaction set.
_START_BATCH = text(
    "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, started_at) "
    "VALUES (:ssid, :entity, :load_kind, 'running', clock_timestamp()) RETURNING load_batch_id"
)
_GET_CURSOR = text(
    "SELECT watermark FROM landing.source_cursor WHERE source_system_id = :ssid AND entity = :entity"
)
_FINISH_BATCH = text(
    "UPDATE landing.load_batch SET status = :status, finished_at = GREATEST(clock_timestamp(), started_at), "
    "rows_received = :received, rows_changed = :changed, rows_rejected = :rejected, "
    "watermark_to = :watermark_to, error = :error "
    "WHERE load_batch_id = :id AND status = 'running'"  # a closed batch is never rewritten
)
# last_success_at is the DATABASE clock (now(), the page transaction's start), like the other
# timestamps of this schema, not the app host's clock (which can drift from the database's). The
# scheduler and landing.v_feed_health read load_batch.finished_at, not this column.
_SAVE_CURSOR = text(
    "INSERT INTO landing.source_cursor (source_system_id, entity, watermark, last_success_at) "
    "VALUES (:ssid, :entity, :watermark, now()) "
    "ON CONFLICT (source_system_id, entity) DO UPDATE SET "
    "watermark = EXCLUDED.watermark, last_success_at = EXCLUDED.last_success_at"
)
_CURRENT_STATE = text(
    "SELECT source_key, payload_hash, is_deleted FROM landing.source_record_current "
    "WHERE source_system_id = :ssid AND entity = :entity "
    "AND source_key = ANY(CAST(:keys AS text[]))"
)
_INSERT_RECORDS = text(
    "INSERT INTO landing.source_record (received_at, source_system_id, entity, source_key, "
    "load_batch_id, payload, payload_hash, is_deleted, source_updated_at) "
    "SELECT :received_at, :ssid, :entity, t.k, :batch_id, CAST(t.p AS jsonb), t.h, t.d, t.u "
    "FROM unnest(CAST(:keys AS text[]), CAST(:payloads AS text[]), CAST(:hashes AS bytea[]), "
    "CAST(:deleted AS boolean[]), CAST(:updated AS timestamptz[])) AS t(k, p, h, d, u)"
)
# Current state FIRST: the upsert takes a row lock per key, so two lanes (a delta and a backfill, or
# two jobs of one feed) writing the same key are serialised here; unchanged keys return nothing.
_UPSERT_CURRENT = text(
    "INSERT INTO landing.source_record_current AS c (source_system_id, entity, source_key, "
    "payload_hash, is_deleted, last_received_at) "
    "SELECT :ssid, :entity, t.k, t.h, t.d, :received_at "
    "FROM unnest(CAST(:keys AS text[]), CAST(:hashes AS bytea[]), CAST(:deleted AS boolean[])) "
    "AS t(k, h, d) "
    "ON CONFLICT (source_system_id, entity, source_key) DO UPDATE SET "
    "payload_hash = EXCLUDED.payload_hash, is_deleted = EXCLUDED.is_deleted, "
    "last_received_at = EXCLUDED.last_received_at "
    "WHERE (c.payload_hash, c.is_deleted) IS DISTINCT FROM "
    "(EXCLUDED.payload_hash, EXCLUDED.is_deleted) "
    "RETURNING source_key"
)
# Backfill: never move current to a possibly OLDER version (current does not track the source's
# timestamp). Only a key with no current row gets one.
_INSERT_CURRENT_IF_ABSENT = text(
    "INSERT INTO landing.source_record_current AS c (source_system_id, entity, source_key, "
    "payload_hash, is_deleted, last_received_at) "
    "SELECT :ssid, :entity, t.k, t.h, t.d, :received_at "
    "FROM unnest(CAST(:keys AS text[]), CAST(:hashes AS bytea[]), CAST(:deleted AS boolean[])) "
    "AS t(k, h, d) "
    "ON CONFLICT (source_system_id, entity, source_key) DO NOTHING"
)
# Backfill history: a version is written once (a replayed chunk finds it and skips it).
_INSERT_RECORDS_IF_NEW = text(
    "INSERT INTO landing.source_record (received_at, source_system_id, entity, source_key, "
    "load_batch_id, payload, payload_hash, is_deleted, source_updated_at) "
    "SELECT :received_at, :ssid, :entity, t.k, :batch_id, CAST(t.p AS jsonb), t.h, t.d, t.u "
    "FROM unnest(CAST(:keys AS text[]), CAST(:payloads AS text[]), CAST(:hashes AS bytea[]), "
    "CAST(:deleted AS boolean[]), CAST(:updated AS timestamptz[])) AS t(k, p, h, d, u) "
    "WHERE NOT EXISTS (SELECT 1 FROM landing.source_record r "
    "WHERE r.source_system_id = :ssid AND r.entity = :entity AND r.source_key = t.k "
    "AND r.payload_hash = t.h AND r.is_deleted = t.d)"
)
_UPSERT_SHADOW = text(
    "INSERT INTO landing.shadow_record (job_id, source_key, payload_hash, projection_hash, is_deleted) "
    "SELECT :job_id, t.k, t.h, t.p, t.d "
    "FROM unnest(CAST(:keys AS text[]), CAST(:hashes AS bytea[]), CAST(:projs AS bytea[]), "
    "CAST(:deleted AS boolean[])) AS t(k, h, p, d) "
    "ON CONFLICT (job_id, source_key) DO UPDATE SET payload_hash = EXCLUDED.payload_hash, "
    "projection_hash = EXCLUDED.projection_hash, is_deleted = EXCLUDED.is_deleted"
)
_ENSURE_SHADOW_PARTITION = text("SELECT landing.shadow_partition_ensure(:job_id)")
_LOAD_CHECKPOINT = text(
    "SELECT page_token, watermark, window_cursor, pages_done, rows_done "
    "FROM landing.ingest_checkpoint WHERE job_id = :job_id"
)
_SAVE_CHECKPOINT = text(
    "INSERT INTO landing.ingest_checkpoint (job_id, page_token, watermark, window_cursor, "
    "pages_done, rows_done) VALUES (:job_id, :page_token, :watermark, :window_cursor, "
    ":pages_done, :rows_done) ON CONFLICT (job_id) DO UPDATE SET "
    "page_token = EXCLUDED.page_token, watermark = EXCLUDED.watermark, "
    "window_cursor = EXCLUDED.window_cursor, pages_done = EXCLUDED.pages_done, "
    "rows_done = EXCLUDED.rows_done"
)
# Plain read (no lock clause): it serves a direct read and a worker that is no longer the owner,
# which must never make the new owner's unit wait.
_JOB_CONTROL = text(
    "SELECT status, lease_owner, control_request, control_requested_by "
    "FROM landing.ingest_job WHERE job_id = :job_id"
)
# The owner's per-page gate: FOR NO KEY UPDATE, held to commit, so a reclaim or a control request
# (both lock the row) cannot change the lease or status under the page write; the heartbeat skips
# the locked row. No row = the job is no longer ours. A SELECT (not an UPDATE) so that a gate on
# every page writes no row version; the lease is renewed at the end of the unit, only when due
# (_JOB_LEASE_RENEW_AT_END: a worker writing pages back to back would otherwise never be renewed,
# the heartbeat skipping the row).
# ``renew_due``: half of the lease is gone, so the unit renews it at its end (and only then).
_JOB_CONTROL_GATE = text(
    "SELECT status, lease_owner, control_request, control_requested_by, "
    "lease_until < clock_timestamp() "
    "+ make_interval(secs => CAST(:lease_s AS double precision) / 2) AS renew_due, "
    "extract(epoch FROM lease_until - clock_timestamp()) AS lease_left_s "
    "FROM landing.ingest_job "
    "WHERE job_id = :job_id AND lease_owner = :owner AND status = 'running' FOR NO KEY UPDATE"
)
# End of a gated unit, just before its commit (see sql_unit_of_work): renew the lease when half of it
# is gone, from the clock (now() is the transaction's START, so a unit that outlasted its lease would
# otherwise commit an already-expired one for a reclaim to take before the next heartbeat). Same fence
# as the gate; the row is still locked by this transaction. It only runs when the gate said the
# renewal is due (``JobGate.renew_due``) or the unit ran until it was (see ``mark_gated``): a unit
# that ends with a fresh lease issues no statement, no row version.
_JOB_LEASE_RENEW_AT_END = text(
    "UPDATE landing.ingest_job "
    "SET lease_until = clock_timestamp() + make_interval(secs => CAST(:lease_s AS double precision)) "
    "WHERE job_id = :job_id AND lease_owner = :owner AND status = 'running' "
    "AND lease_until < clock_timestamp() "
    "+ make_interval(secs => CAST(:lease_s AS double precision) / 2)"
)
# The (job_id, owner) a gate locked in the transaction of this AsyncConnection. Keyed on the
# AsyncConnection object (one per checkout, so nothing leaks to the next user of the pooled DBAPI
# connection), weakly (the entry dies with the per-checkout AsyncConnection; a unit that raised never
# consumes it), and never read through conn.info (which raises on an invalidated connection and
# would mask the real error).
_GATED: weakref.WeakKeyDictionary[AsyncConnection, tuple[int, str, float]] = (
    weakref.WeakKeyDictionary()
)


def mark_gated(conn: AsyncConnection, job_id: int, owner: str, due_in_s: float = 0.0) -> None:
    """Record that this transaction's gate holds ``job_id`` for ``owner``: its lease is renewed at
    the end of the unit once ``due_in_s`` seconds have passed (0 = always; the lease is due now).
    A unit that ends before that issues no statement at all."""
    _GATED[conn] = (job_id, owner, time.monotonic() + max(0.0, due_in_s))


#: Called by ``sql_unit_of_work`` after a unit COMMITTED a lease renewal, with the age in seconds of
#: the instant just before the renewing UPDATE (``time.monotonic()`` based): the worker takes it as
#: proof the lease was alive then. A ContextVar, so each job's task has its own. Not called when the
#: unit did not renew (lease not due) or did not commit. Must not raise (the worker's is a dict write).
LEASE_RENEWED: ContextVar[Callable[[float], None] | None] = ContextVar(
    "cem_lease_renewed", default=None
)


async def renew_gated_lease(conn: AsyncConnection) -> float | None:
    """Renew, when due, the lease of the job this transaction's gate holds (call before commit).
    Due = half of the lease was gone at the gate, or the unit has run long enough to get there.
    Returns the ``time.monotonic()`` taken just before the UPDATE when it matched the row, else
    None (nothing due, or the row is no longer ours)."""
    gated = _GATED.pop(conn, None)
    if gated is None or time.monotonic() < gated[2]:
        return None
    job_id, owner = gated[0], gated[1]
    at = time.monotonic()
    result = await conn.execute(
        _JOB_LEASE_RENEW_AT_END,
        {"job_id": job_id, "owner": owner, "lease_s": float(get_settings().ingest_lease_s)},
    )
    return at if result.rowcount == 1 else None


_LINK_BATCH = text(
    "INSERT INTO landing.ingest_job_batch (load_batch_id, job_id, segment) "
    "SELECT :batch_id, :job_id, COALESCE(max(segment), 0) + 1 "
    "FROM landing.ingest_job_batch WHERE job_id = :job_id"
)
# Leaving 'running': clear the lease and any control request in the same UPDATE (schema CHECKs).
_END_JOB = text(
    "UPDATE landing.ingest_job SET status = :status, lease_owner = NULL, lease_until = NULL, "
    "control_request = NULL, control_requested_by = NULL, last_error = :error, "
    "finished_at = CASE WHEN CAST(:status AS text) IN ('succeeded','failed','cancelled') "
    "THEN clock_timestamp() END "
    "WHERE job_id = :job_id AND lease_owner = :owner AND status = 'running'"
)
# Recording rejects (LandingStore.reject). An OPEN reject (resolved_at IS NULL) of a source system,
# entity, key and reason is ONE row (the partial unique index rejected_row_open_key_idx);
# a bad item re-read on every run stays one row. The baseline creates the index, but it can be dropped or left
# invalid (a failed CREATE INDEX CONCURRENTLY), so reject() asks whether a valid unique index of that name exists (once
# per call) and picks:
#   _INSERT_PLAIN    no index (and every row without a usable key): a plain INSERT, as before this
#                    change: no lookup, no refresh, no ON CONFLICT, so a primary-key collision raises.
#                    If the index is created between the check and the insert, the insert fails on
#                    the index (a UniqueViolation naming it) and the same rows go through the upsert.
#   _UPSERT_REJECTS  index present: rows not yet there as an unchanged open reject are inserted, in
#                    (key, reason) order, with ON CONFLICT on the index's own columns and predicate.
#                    A repeat with another, non-NULL payload refreshes payload and load_batch_id
#                    (rejected_at stays the first-seen time); a NULL payload never overwrites. The
#                    NOT EXISTS prefilter skips an open reject that already holds the payload, so an
#                    unchanged repeat touches and locks nothing (a person resolving it does not block
#                    the loader). The prefilter is limited to the slice's own keys (ANY(:keys)), so with
#                    no statistics the planner cannot join the slice with every open row of the feed.
#                    The inferred target means a primary-key collision raises.
#   _INSERT_REJECTS_KEEP  the same for a backfill, which only adds what is absent: an older version
#                    never replaces the open reject's newer payload.
# The payload is chosen in SQL: the last one if jsonb accepts it (pg_input_is_valid), else the latest
# earlier distinct one, else none; JSON null counts as none. So a refused payload costs nothing extra;
# only an error the database raises for a payload anyway (stack depth) bisects the slice and stores
# the single row without payload. The key-usable predicate below is the index's, spelled out once:
# whitespace is exactly the characters of Python's str.strip(), independent of the locale.
OPEN_KEY_PREDICATE = (
    r"source_key ~ '[^\u0009-\u000d\u001c-\u001f\u0020\u0085\u00a0\u1680\u2000-\u200a"
    r"\u2028\u2029\u202f\u205f\u3000]' AND octet_length(source_key) <= 2048"
)
_INDEX_USABLE = text(
    "SELECT EXISTS (SELECT 1 FROM pg_index i WHERE i.indexrelid = "
    "to_regclass('landing.rejected_row_open_key_idx') AND i.indisvalid AND i.indisunique)"
)
_INCOMING_ROWS = (
    "(SELECT t.k, t.r, t.n, COALESCE("
    "CASE WHEN pg_input_is_valid(t.p, 'jsonb') THEN CAST(t.p AS jsonb) END, "
    "CASE WHEN pg_input_is_valid(t.q, 'jsonb') THEN CAST(t.q AS jsonb) END) AS p "
    "FROM unnest(CAST(:keys AS text[]), CAST(:reasons AS text[]), CAST(:payloads AS text[]), "
    "CAST(:earlier AS text[])) WITH ORDINALITY AS t(k, r, p, q, n)) s"
)
_INSERT_HEAD = (
    "INSERT INTO landing.rejected_row (source_system_id, entity, source_key, load_batch_id, "  # noqa: S608
    "reason, payload, rejected_at) "
    "SELECT :ssid, :entity, s.k, :batch_id, s.r, s.p, :now FROM " + _INCOMING_ROWS
)
_OPEN_MATCH = (
    "SELECT 1 FROM landing.rejected_row r WHERE r.source_system_id = :ssid AND r.entity = :entity "  # noqa: S608
    "AND r.resolved_at IS NULL AND r.source_key = s.k AND "
    "r.source_key = ANY(CAST(:keys AS text[])) AND "  # the plan may not scan the feed's open rows
    + OPEN_KEY_PREDICATE.replace("source_key", "r.source_key")
    + " AND md5(r.reason) = md5(s.r) AND r.reason = s.r"
)
_OPEN_KEY_TARGET = (
    " ON CONFLICT (source_system_id, entity, source_key, md5(reason)) "
    "WHERE resolved_at IS NULL AND " + OPEN_KEY_PREDICATE
)
_INSERT_PLAIN = text(_INSERT_HEAD + " ORDER BY s.n")
_UPSERT_REJECTS = text(
    _INSERT_HEAD
    + " WHERE NOT EXISTS ("
    + _OPEN_MATCH
    + " AND (s.p IS NULL OR r.payload = s.p)) ORDER BY s.n"
    + _OPEN_KEY_TARGET
    + " DO UPDATE SET payload = EXCLUDED.payload, load_batch_id = EXCLUDED.load_batch_id "
    "WHERE EXCLUDED.payload IS NOT NULL AND rejected_row.reason = EXCLUDED.reason "
    "AND rejected_row.payload IS DISTINCT FROM EXCLUDED.payload"
)
_INSERT_REJECTS_KEEP = text(
    _INSERT_HEAD
    + " WHERE NOT EXISTS ("
    + _OPEN_MATCH
    + ") ORDER BY s.n"
    + _OPEN_KEY_TARGET
    + " DO NOTHING"
)
_FC_BEGIN = text(
    "INSERT INTO landing.full_compare_state (job_id) VALUES (:job_id) ON CONFLICT (job_id) DO NOTHING"
)
_FC_GET = text(
    "SELECT job_id, started_at, phase, seen_count, live_count, candidate_count, deleted_count, "
    "sweep_after_key, restarts FROM landing.full_compare_state WHERE job_id = :job_id"
)
# The pass's sentinel: a seen row with the empty key, written in the pass's FIRST page transaction.
# No real key is empty (the runner never records one), and the row is not counted in seen_count. The
# UNLOGGED seen table is emptied whole by a crash or failover, so seen_count > 0 without the
# sentinel means keys were lost: an O(1) probe instead of counting tens of millions of rows.
FC_SENTINEL = ""
_FC_SENTINEL_ADD = text(
    "INSERT INTO landing.full_compare_seen (job_id, source_key) VALUES (:job_id, :key) "
    "ON CONFLICT (job_id, source_key) DO NOTHING"
)
_FC_SENTINEL_PROBE = text(
    "SELECT EXISTS (SELECT 1 FROM landing.full_compare_seen "
    "WHERE job_id = :job_id AND source_key = :key)"
)
_FC_ADD_SEEN = text(
    "WITH ins AS (INSERT INTO landing.full_compare_seen (job_id, source_key) "
    "SELECT :job_id, k FROM unnest(CAST(:keys AS text[])) AS t(k) "
    "ON CONFLICT (job_id, source_key) DO NOTHING RETURNING 1) "
    "UPDATE landing.full_compare_state SET seen_count = seen_count + (SELECT count(*) FROM ins) "
    "WHERE job_id = :job_id RETURNING (SELECT count(*) FROM ins)"
)
# Key order: the sentinel (the empty key) goes first, so a restart that is interrupted half way
# leaves the pass visibly lost and is resumed, never mistaken for an intact one.
# Keyset: each batch resumes AFTER the last key the previous one deleted (:after), so the scan never
# walks back over the dead index entries of what it already deleted. One round trip: the number
# deleted and the last key.
_FC_DELETE_SEEN = text(
    "WITH d AS (DELETE FROM landing.full_compare_seen WHERE (job_id, source_key) IN "
    "(SELECT job_id, source_key FROM landing.full_compare_seen WHERE job_id = :job_id "
    "AND (CAST(:after AS text) IS NULL OR source_key > CAST(:after AS text)) "
    "ORDER BY source_key LIMIT :n) RETURNING source_key) "
    "SELECT count(*), max(source_key) FROM d"
)
_FC_RESET = text(
    "UPDATE landing.full_compare_state SET phase = 'paging', seen_count = 0, live_count = NULL, "
    "candidate_count = NULL, deleted_count = 0, sweep_after_key = NULL, started_at = now(), "
    "restarts = restarts + 1 WHERE job_id = :job_id"
)
# One key-range slice of the sweep-start count (the same live / missing rules as the SQL function
# landing.full_compare_candidates, but bounded: one slice per transaction, so no long statement runs
# under the job row's lock). Scans ALL current keys after :after (deleted ones too, so the walk is a
# plain primary-key range scan) and counts the live, not-seen-since-the-start ones.
_FC_CANDIDATES_SLICE = text(
    "WITH s AS (SELECT c.source_key, c.is_deleted, c.last_received_at "
    "FROM landing.source_record_current c "
    "WHERE c.source_system_id = :ssid AND c.entity = :entity "
    "AND (CAST(:after AS text) IS NULL OR c.source_key > CAST(:after AS text)) "
    "ORDER BY c.source_key LIMIT :n) "
    "SELECT count(*) FILTER (WHERE NOT s.is_deleted AND s.last_received_at < :started) AS live, "
    "count(*) FILTER (WHERE NOT s.is_deleted AND s.last_received_at < :started "
    "AND NOT EXISTS (SELECT 1 FROM landing.full_compare_seen x "
    "WHERE x.job_id = :job_id AND x.source_key = s.source_key)) AS missing, "
    "count(*) AS scanned, max(s.source_key) AS last_key FROM s"
)
# While phase is 'paging', sweep_after_key is the candidate count's resume key and live_count /
# candidate_count are its running totals (the table's CHECKs allow counts in the paging phase).
_FC_CANDIDATES_SAVE = text(
    "UPDATE landing.full_compare_state SET live_count = :live, candidate_count = :missing, "
    "sweep_after_key = :after WHERE job_id = :job_id"
)
_FC_SET_PHASE = text(
    "UPDATE landing.full_compare_state SET phase = :phase, live_count = :live, "
    "candidate_count = :candidates, sweep_after_key = NULL WHERE job_id = :job_id"
)
_FC_SWEEP = text(
    "SELECT marked, scanned, last_key FROM landing.full_compare_sweep("
    "CAST(:job_id AS bigint), CAST(:ssid AS smallint), :entity, CAST(:batch_id AS bigint), "
    "CAST(:started AS timestamptz), CAST(:after AS text), CAST(:n AS integer), "
    "CAST(:ratio AS numeric), CAST(:allow AS bigint))"
)
_FC_PROGRESS = text(
    "UPDATE landing.full_compare_state SET deleted_count = :deleted, sweep_after_key = :after, "
    "phase = :phase WHERE job_id = :job_id"
)
FC_DELETE_BATCH = 50_000


class JobGate(NamedTuple):
    status: str
    lease_owner: str | None
    control_request: str | None
    requested_by: str | None  # control_requested_by: who asked for the pending request
    renew_due: bool = False  # an owner's gate only: half of the lease is gone, renew it at unit end


@dataclass(frozen=True, slots=True)
class FullCompareState:
    job_id: int
    started_at: datetime
    phase: str  # paging | sweep | done
    seen_count: int
    live_count: int | None
    candidate_count: int | None
    deleted_count: int
    sweep_after_key: str | None
    restarts: int


@dataclass(frozen=True, slots=True)
class FeedInfo:
    feed_id: int
    source_system_id: int
    entity: str
    lands_in: str  # 'landing' | 'core'
    is_enabled: bool
    retired_at: datetime | None


@dataclass(frozen=True, slots=True)
class WriteRow:
    """A validated record, ready to write: UTC timestamp, canonical JSON and its hash."""

    record: SourceRecord
    payload_json: str
    payload_hash: bytes
    projection_hash: bytes | None = None  # only computed for shadow runs


@dataclass(frozen=True, slots=True)
class Checkpoint:
    page_token: str | None = None
    watermark: str | None = None
    window_cursor: datetime | None = None
    pages_done: int = 0
    rows_done: int = 0


@dataclass(frozen=True, slots=True)
class JobRow:
    job_id: int
    kind: str  # scheduled | manual | backfill | shadow | parity
    source_system_id: int
    source_system: str  # code
    entity: str
    status: str
    priority: int
    requested_by: str
    start_watermark: str | None
    window_from: datetime | None
    window_to: datetime | None
    attempts: int
    max_attempts: int
    lease_owner: str | None
    control_request: str | None = None

    @classmethod
    def from_mapping(cls, row: Mapping[Any, Any]) -> JobRow:
        names = cls.__dataclass_fields__.keys()
        return cls(**{k: row[k] for k in names})


@dataclass(frozen=True, slots=True)
class Reject:
    source_key: str | None
    reason: str
    payload_json: str | None
    sqlstate: str | None = None  # set when the database refused the row (systemic-error check)


#: The longest key (in UTF-8 bytes) the unique index takes; a longer one is recorded as
#: a row of its own (the runner clips keys to 512 characters, 2048 bytes, so none reaches this).
MAX_INDEXED_KEY_BYTES = 2048
#: Rows of one reject() call go to the database in slices of this many, in order.
REJECT_SLICE = 1000
#: ... or until their payload texts add up to this many characters (a message of 1 GB fails).
REJECT_SLICE_BYTES = 64_000_000
OPEN_KEY_INDEX = "rejected_row_open_key_idx"


class RejectIndexUnusableError(RuntimeError):
    """``rejected_row_open_key_idx`` exists but ON CONFLICT cannot use it: drop it and rebuild."""

    safe_to_store = True  # fixed text, no source values: the job's last_error shows it
    retryable = False  # it stays broken until an operator drops and rebuilds the index


@dataclass(slots=True)
class _Pending:
    """A reject on its way to the database: its payload candidates (the last one given for the key
    and reason, and the latest earlier distinct one; the database takes the first it can store)."""

    key: str | None
    reason: str
    payload: str | None
    earlier: str | None = None


def _usable_payload(payload: str | None) -> str | None:
    """The payload text to send, or None: JSON null is no payload, and a text a text column cannot
    carry (a NUL, a lone surrogate) is none either; jsonb's own refusals are decided in SQL."""
    if payload is None or payload.strip() == "null":
        return None
    if "\x00" in payload or not is_utf8_encodable(payload):
        return None
    return payload


def _reason_digest(reason: str) -> str:
    """What the unique index sees of a reason (md5), so that reasons it cannot tell apart collapse."""
    return hashlib.md5(reason.encode(), usedforsecurity=False).hexdigest()


def _is_payload_error(exc: BaseException) -> bool:
    """An error the database raises for a payload value (as opposed to a collision or anything else,
    which must surface): bad value, text it cannot encode, JSON nested beyond the stack depth."""
    return isinstance(exc, DataError | UnicodeEncodeError) or sqlstate_of(exc) == "54001"


def _is_open_key_violation(exc: BaseException) -> bool:
    diag = getattr(getattr(exc, "orig", None), "diag", None)
    return (
        isinstance(exc, IntegrityError) and getattr(diag, "constraint_name", None) == OPEN_KEY_INDEX
    )


# A full_compare sweep only marks keys last received before the run began. ``started_at`` is the
# database clock, but page writes stamp ``last_received_at`` with the writing process's clock, so a
# writer whose clock runs behind could stamp a key it just wrote earlier than ``started_at``. The cutoff
# is moved back by this margin; that only ever marks fewer keys (a key skipped now is swept next run).
FC_CLOCK_SKEW_MARGIN = timedelta(minutes=5)


def sweep_cutoff(state: FullCompareState) -> datetime:
    return state.started_at - FC_CLOCK_SKEW_MARGIN


class LandingStore:
    """Landing reads/writes on one open transaction (see ``cem.db.transaction.transaction``)."""

    def __init__(self, conn: AsyncConnection) -> None:
        self.conn = conn

    def savepoint(self) -> AbstractAsyncContextManager[Any]:
        """SAVEPOINT per row/group: rolled back on exception, so one bad row cannot fail the batch."""
        return self.conn.begin_nested()

    async def find_feed(self, source_system: str, entity: str) -> FeedInfo | None:
        row = (
            (await self.conn.execute(_FIND_FEED, {"code": source_system, "entity": entity}))
            .mappings()
            .first()
        )
        return FeedInfo(**row) if row else None

    async def start_batch(self, feed: FeedInfo, load_kind: str) -> int:
        result = await self.conn.execute(
            _START_BATCH,
            {"ssid": feed.source_system_id, "entity": feed.entity, "load_kind": load_kind},
        )
        return int(result.scalar_one())

    async def get_watermark(self, feed: FeedInfo) -> str | None:
        result = await self.conn.execute(
            _GET_CURSOR, {"ssid": feed.source_system_id, "entity": feed.entity}
        )
        value = result.scalar_one_or_none()
        return None if value is None else str(value)

    async def finish_batch(
        self,
        batch_id: int,
        *,
        status: str,
        received: int,
        changed: int,
        rejected: int,
        watermark_to: str | None,
        error: str | None,
    ) -> bool:
        """Close a batch ('succeeded' | 'failed' | 'stopped'), stamping ``finished_at`` from the
        database clock. Guarded: only a still-'running' batch is updated, so a batch the lease
        reclaim already closed is never rewritten. True if closed."""
        result = await self.conn.execute(
            _FINISH_BATCH,
            {
                "id": batch_id,
                "status": status,
                "received": received,
                "changed": changed,
                "rejected": rejected,
                "watermark_to": watermark_to,
                "error": error,
            },
        )
        return bool(result.rowcount)

    async def save_cursor(self, feed: FeedInfo, watermark: str) -> None:
        await self.conn.execute(
            _SAVE_CURSOR,
            {"ssid": feed.source_system_id, "entity": feed.entity, "watermark": watermark},
        )

    async def current_state(
        self, feed: FeedInfo, keys: Sequence[str]
    ) -> dict[str, tuple[bytes, bool]]:
        """``source_key -> (payload_hash, is_deleted)`` from ``source_record_current``."""
        if not keys:
            return {}
        result = await self.conn.execute(
            _CURRENT_STATE,
            {"ssid": feed.source_system_id, "entity": feed.entity, "keys": list(keys)},
        )
        return {
            str(r["source_key"]): (bytes(r["payload_hash"]), bool(r["is_deleted"]))
            for r in result.mappings().all()
        }

    async def write_records(
        self,
        feed: FeedInfo,
        batch_id: int,
        rows: Sequence[WriteRow],
        received_at: datetime,
        *,
        backfill: bool = False,
    ) -> int:
        """Write changed versions; returns how many versions were written (rows that changed).

        Live (delta) write: upsert ``source_record_current`` FIRST, only where the hash or the deleted
        flag differs, ``RETURNING`` the keys that really changed (the upsert's row locks serialise two
        lanes writing one key; unchanged rows return nothing), then insert ``source_record`` history
        for exactly those keys. Where a key repeats inside ``rows`` the last version wins.

        Backfill write: ``source_record_current`` has no source timestamp, so a historical row can
        not be compared with the current one. Backfill therefore never moves current: it creates the
        current row only for a key that has none, and writes each version into history once (a
        version already in history is skipped, so a replayed chunk adds nothing). Readers order
        history by ``source_updated_at``, not ``received_at``.
        """
        if not rows:
            return 0
        common = {"ssid": feed.source_system_id, "entity": feed.entity, "received_at": received_at}
        # Last version wins inside one statement. Keys in sorted order: two lanes upserting
        # overlapping keys then take their row locks in the same order (no deadlock).
        last = {r.record.source_key: r for r in rows}
        latest = {k: last[k] for k in sorted(last)}
        current_args = {
            **common,
            "keys": list(latest),
            "hashes": [r.payload_hash for r in latest.values()],
            "deleted": [r.record.is_deleted for r in latest.values()],
        }
        if backfill:
            await self.conn.execute(_INSERT_CURRENT_IF_ABSENT, current_args)
            versions = list(
                {
                    (r.record.source_key, r.payload_hash, r.record.is_deleted): r for r in rows
                }.values()
            )
            inserted = await self._insert_history(
                common, batch_id, versions, _INSERT_RECORDS_IF_NEW
            )
            return inserted
        changed_keys = set((await self.conn.execute(_UPSERT_CURRENT, current_args)).scalars().all())
        changed = [latest[k] for k in latest if k in changed_keys]
        await self._insert_history(common, batch_id, changed, _INSERT_RECORDS)
        return len(changed)

    async def _insert_history(
        self, common: dict[str, Any], batch_id: int, rows: Sequence[WriteRow], statement: Any
    ) -> int:
        if not rows:
            return 0
        result = await self.conn.execute(
            statement,
            {
                **common,
                "batch_id": batch_id,
                "keys": [r.record.source_key for r in rows],
                "payloads": [r.payload_json for r in rows],
                "hashes": [r.payload_hash for r in rows],
                "deleted": [r.record.is_deleted for r in rows],
                "updated": [r.record.source_updated_at for r in rows],
            },
        )
        return int(result.rowcount)

    async def ensure_shadow_partition(self, job_id: int) -> None:
        """Create (idempotently) the partition ``landing.shadow_record_j<job_id>`` of a running shadow
        job. Must run, in its own short transaction, before the job's first page: a row of a job
        without a partition fails with SQLSTATE 23514, which the runner treats as systemic."""
        await self.conn.execute(_ENSURE_SHADOW_PARTITION, {"job_id": job_id})

    async def write_shadow(self, job_id: int, rows: Sequence[WriteRow]) -> int:
        """Shadow run: keys and hashes only. Nothing reaches source_record*, core or the cursor."""
        if not rows:
            return 0
        latest = {r.record.source_key: r for r in rows}
        await self.conn.execute(
            _UPSERT_SHADOW,
            {
                "job_id": job_id,
                "keys": list(latest),
                "hashes": [r.payload_hash for r in latest.values()],
                "projs": [r.projection_hash for r in latest.values()],
                "deleted": [r.record.is_deleted for r in latest.values()],
            },
        )
        return len(rows)

    async def load_checkpoint(self, job_id: int) -> Checkpoint:
        row = (await self.conn.execute(_LOAD_CHECKPOINT, {"job_id": job_id})).mappings().first()
        return Checkpoint(**row) if row else Checkpoint()

    async def save_checkpoint(self, job_id: int, cp: Checkpoint) -> None:
        await self.conn.execute(
            _SAVE_CHECKPOINT,
            {
                "job_id": job_id,
                "page_token": cp.page_token,
                "watermark": cp.watermark,
                "window_cursor": cp.window_cursor,
                "pages_done": cp.pages_done,
                "rows_done": cp.rows_done,
            },
        )

    async def job_gate(self, job_id: int, owner: str | None = None) -> JobGate:
        """The job's (status, lease_owner, control_request, control_requested_by), read between
        pages. With ``owner`` the read row-locks that owner's running job until the transaction ends
        (FOR NO KEY UPDATE), so its lease cannot change under a page write, and, only when half of
        the lease is gone (``renew_due``), marks it for the end-of-unit renewal (see
        ``sql_unit_of_work``); if the job is not ours (or not running)
        nothing is locked or renewed and the current state is returned by a plain read (the caller's
        verdict is 'lost'). Without ``owner`` it is a plain read."""
        if owner is not None:
            p = {
                "job_id": job_id,
                "owner": owner,
                "lease_s": float(get_settings().ingest_lease_s),
            }
            gated = (await self.conn.execute(_JOB_CONTROL_GATE, p)).one_or_none()
            if gated is not None:
                renew_due = bool(gated[4])
                # Renewed before the commit, but only once half of the lease is gone: now when it
                # already is, else when the unit has run for the difference (a long unit still ends
                # with a valid lease, a short one writes nothing).
                half = float(get_settings().ingest_lease_s) / 2
                mark_gated(self.conn, job_id, owner, 0.0 if renew_due else float(gated[5]) - half)
                return JobGate(str(gated[0]), gated[1], gated[2], gated[3], renew_due)
        row = (await self.conn.execute(_JOB_CONTROL, {"job_id": job_id})).one()
        return JobGate(str(row[0]), row[1], row[2], row[3])

    async def job_control(
        self, job_id: int, owner: str | None = None
    ) -> tuple[str, str | None, str | None]:
        """(status, lease_owner, control_request) of a job: ``job_gate`` without the requester."""
        gate = await self.job_gate(job_id, owner)
        return gate.status, gate.lease_owner, gate.control_request

    async def record_honoured(self, job_id: int, action: str, actor: str | None) -> None:
        """Log that this worker applied the pending ``action`` request (job control log, outcome
        'honoured', actor = who asked). Call in the transaction that applies it, before ``end_job``
        clears ``control_requested_by``."""
        from cem.ingestion.jobs import record_control  # jobs imports this module

        await record_control(self.conn, job_id, action, "honoured", actor or "unknown")

    async def record_dropped(self, job_id: int, action: str, actor: str | None) -> None:
        """Log that the pending ``action`` request never took effect: the run ended (it finished at
        its last page) before the request could be applied (job control log, outcome 'dropped',
        actor = who asked). Call in the transaction that ends the job, before ``end_job`` clears
        ``control_requested_by``."""
        from cem.ingestion.jobs import record_control  # jobs imports this module

        await record_control(self.conn, job_id, action, "dropped", actor or "unknown")

    async def release_job(self, job_id: int, owner: str) -> None:
        """Give a job this worker holds back to 'queued', counting no attempt (owner-fenced:
        ``JobStore.release``). For a run that stopped on a request that was withdrawn since."""
        from cem.ingestion.jobs import JobStore  # jobs imports this module

        await JobStore(self.conn).release(job_id, owner)

    async def fail_job(self, job_id: int, owner: str, error: str | None) -> bool:
        """End a job this worker holds as 'failed' and count the attempt (``JobStore.fail``).
        False when the owner fence matched nothing (the lease was reclaimed first)."""
        from cem.ingestion.jobs import JobStore  # jobs imports this module

        return await JobStore(self.conn).fail(job_id, owner, error)

    async def link_batch(self, job_id: int, batch_id: int) -> None:
        await self.conn.execute(_LINK_BATCH, {"job_id": job_id, "batch_id": batch_id})

    async def end_job(
        self,
        job_id: int,
        owner: str,
        status: str,
        error: str | None,
    ) -> None:
        """Move a job this worker holds out of 'running' (succeeded / paused / cancelled);
        ``finished_at`` is the database clock."""
        await self.conn.execute(
            _END_JOB, {"job_id": job_id, "owner": owner, "status": status, "error": error}
        )

    # ---- full_compare ----------------------------------------------------------------------

    async def fc_begin(self, job_id: int) -> FullCompareState:
        """The job's full_compare state row, created (phase 'paging') if missing."""
        await self.conn.execute(_FC_BEGIN, {"job_id": job_id})
        return await self.fc_state(job_id)

    async def fc_get(self, job_id: int) -> FullCompareState | None:
        """The job's state row, or None when it has never run as full_compare."""
        row = (await self.conn.execute(_FC_GET, {"job_id": job_id})).mappings().first()
        return FullCompareState(**row) if row else None

    async def fc_state(self, job_id: int) -> FullCompareState:
        row = (await self.conn.execute(_FC_GET, {"job_id": job_id})).mappings().one()
        return FullCompareState(**row)

    async def fc_seen_intact(self, state: FullCompareState) -> bool:
        """The seen keys the state says it recorded are still there (UNLOGGED: a crash or failover
        empties the table whole). O(1): when keys were recorded, the pass's sentinel row must exist
        (see ``FC_SENTINEL``); nothing recorded means nothing to lose."""
        if state.seen_count == 0:
            return True
        probe = {"job_id": state.job_id, "key": FC_SENTINEL}
        return bool((await self.conn.execute(_FC_SENTINEL_PROBE, probe)).scalar_one())

    async def fc_add_seen(
        self, job_id: int, keys: Sequence[str], *, first_page: bool = False
    ) -> int:
        """Record keys the source returned (same transaction as the page); returns newly added.
        ``first_page``: this is the pass's first page, so also write its sentinel row."""
        if first_page:
            await self.conn.execute(_FC_SENTINEL_ADD, {"job_id": job_id, "key": FC_SENTINEL})
        unique = [k for k in dict.fromkeys(keys) if k != FC_SENTINEL]
        if not unique:
            return 0
        result = await self.conn.execute(_FC_ADD_SEEN, {"job_id": job_id, "keys": unique})
        return int(result.scalar_one())

    async def fc_delete_seen_batch(self, job_id: int, after: str | None = None) -> str | None:
        """Delete one batch (``FC_DELETE_BATCH``, key order) of the job's seen keys, resuming after
        the key ``after`` (keyset: no rescan from the front). Returns the last key deleted while more
        may remain (pass it as ``after`` next), or None once the keys are gone. One batch per
        transaction: a restart never holds one long delete."""
        row = (
            await self.conn.execute(
                _FC_DELETE_SEEN, {"job_id": job_id, "after": after, "n": FC_DELETE_BATCH}
            )
        ).one()
        return None if int(row[0]) < FC_DELETE_BATCH else str(row[1])

    async def fc_reset(self, job_id: int) -> None:
        """Start the pass over, once its seen keys are deleted: reset checkpoint and state."""
        await self.save_checkpoint(job_id, Checkpoint())
        await self.conn.execute(_FC_RESET, {"job_id": job_id})

    async def fc_candidates_step(
        self, feed: FeedInfo, state: FullCompareState, batch: int
    ) -> tuple[int, int, bool]:
        """One key-range slice of the sweep-start count, in the caller's transaction. Adds the
        slice's live and missing counts to the running totals kept in the state row and moves its
        resume key. Returns (live, missing, finished): the totals so far, and True once the whole
        feed was counted (the totals are then final and the resume key is cleared)."""
        resuming = state.sweep_after_key is not None
        row = (
            await self.conn.execute(
                _FC_CANDIDATES_SLICE,
                {
                    "job_id": state.job_id,
                    "ssid": feed.source_system_id,
                    "entity": feed.entity,
                    "after": state.sweep_after_key,
                    "n": batch,
                    "started": sweep_cutoff(state),
                },
            )
        ).one()
        live = ((state.live_count or 0) if resuming else 0) + int(row[0])
        missing = ((state.candidate_count or 0) if resuming else 0) + int(row[1])
        finished = int(row[2]) < batch
        await self.conn.execute(
            _FC_CANDIDATES_SAVE,
            {
                "job_id": state.job_id,
                "live": live,
                "missing": missing,
                "after": None if finished else row[3],
            },
        )
        return live, missing, finished

    async def fc_set_phase(
        self, job_id: int, phase: str, live: int | None, candidates: int | None
    ) -> None:
        await self.conn.execute(
            _FC_SET_PHASE,
            {"job_id": job_id, "phase": phase, "live": live, "candidates": candidates},
        )

    async def fc_sweep_slice(
        self,
        feed: FeedInfo,
        state: FullCompareState,
        batch_id: int,
        batch: int,
        max_delete_ratio: Decimal,
        always_allow: int,
    ) -> tuple[int, str | None]:
        """One sweep slice plus its state update, in the caller's transaction. Returns
        (marked, last_key); last_key None = the feed is fully swept (phase becomes 'done').

        The database re-checks the pass on every slice and raises SQLSTATE CF001 (seen keys lost:
        restart), CF002 (refused: share above ``max_delete_ratio`` unless at most ``always_allow``
        keys, or an empty listing over a live feed) or CF003 (state not in phase 'sweep')."""
        row = (
            await self.conn.execute(
                _FC_SWEEP,
                {
                    "job_id": state.job_id,
                    "ssid": feed.source_system_id,
                    "entity": feed.entity,
                    "batch_id": batch_id,
                    "started": sweep_cutoff(state),
                    "after": state.sweep_after_key,
                    "n": batch,
                    "ratio": max_delete_ratio,
                    "allow": always_allow,
                },
            )
        ).one()
        marked, last_key = int(row[0]), row[2]
        await self.conn.execute(
            _FC_PROGRESS,
            {
                "job_id": state.job_id,
                "deleted": state.deleted_count + marked,
                "after": last_key,
                "phase": "done" if last_key is None else "sweep",
            },
        )
        return marked, last_key

    async def write_core(self, loader: Loader, rows: Sequence[WriteRow]) -> int:
        """Feeds with ``lands_in = 'core'``: the loader's own core writer, same transaction."""
        return await loader.load_core(self.conn, [r.record for r in rows])

    async def reject(
        self, feed: FeedInfo, batch_id: int, rejects: Sequence[Reject], *, backfill: bool = False
    ) -> None:
        """Record rows nobody could place. Call it ONCE per page (a page's chunk rejects and its
        ``page.rejects``): rows go in (key, reason) order, in slices, which keeps the delta and
        backfill lanes of one feed from deadlocking on each other. (A bulk resolve of rejects by
        a person can still deadlock with a loader that CHANGES the rows it locks; README gives the
        ordered statement.)

        With the unique index an OPEN reject of the same source system, entity, key and reason
        is not added again: a different, non-NULL payload refreshes it (a backfill never does: it
        only adds what is absent), the same one writes nothing and locks nothing, a NULL payload
        never overwrites. A reject without a usable key (NULL, blank, NUL or lone surrogate, which
        text columns cannot hold, or longer than the index takes) is always recorded as its own row.
        Without the index (the code is deployed first) rows are inserted as before. Per key and
        reason only the last two distinct payloads are kept, and the database takes the last that
        jsonb accepts.

        A key with a NUL or a lone surrogate (not valid UTF-8) is stored as NULL, a blank key
        (nothing but whitespace) too, and both are dropped from the reason."""
        if not rejects:
            return
        keyed: dict[tuple[str, str], _Pending] = {}  # (key, md5 of the reason): what the index sees
        keyless: list[_Pending] = []
        for r in rejects:
            key = r.source_key
            if key is not None and ("\x00" in key or not is_utf8_encodable(key) or not key.strip()):
                key = None
            reason = utf8_safe(r.reason)
            payload = _usable_payload(r.payload_json)
            if key is None or len(key.encode()) > MAX_INDEXED_KEY_BYTES:
                keyless.append(_Pending(key, reason, payload))
                continue
            entry = keyed.setdefault((key, _reason_digest(reason)), _Pending(key, reason, payload))
            if payload is not None and payload != entry.payload:
                entry.earlier, entry.payload = entry.payload, payload  # the last one wins
        pending = sorted(keyed.values(), key=lambda e: (e.key or "", e.reason))
        base = {
            "ssid": feed.source_system_id,
            "entity": feed.entity,
            "batch_id": batch_id,
            "now": datetime.now(UTC),
        }
        if pending:
            indexed = _INSERT_REJECTS_KEEP if backfill else _UPSERT_REJECTS
            if (await self.conn.execute(_INDEX_USABLE)).scalar_one():
                # A DROP INDEX between this check and the statement fails the page once (42P10,
                # retried by the run); it is the documented forward fix, not a routine event.
                await self._record_rejects(indexed, base, pending)
            else:
                try:
                    await self._record_rejects(_INSERT_PLAIN, base, pending)
                except IntegrityError as exc:
                    if not _is_open_key_violation(exc):
                        raise
                    if not (await self.conn.execute(_INDEX_USABLE)).scalar_one():
                        # the index exists and is enforced, but cannot be used by ON CONFLICT
                        # (invalid but ready, e.g. left by a failed CREATE INDEX CONCURRENTLY)
                        raise RejectIndexUnusableError(
                            f"landing.{OPEN_KEY_INDEX} exists but is invalid or still being built concurrently: "
                            f"DROP INDEX landing.{OPEN_KEY_INDEX}, then run "
                            f"create it again with the CREATE UNIQUE INDEX {OPEN_KEY_INDEX} statement of migrations/sql/0001_baseline.sql"
                        ) from exc
                    # the index was created between the check and the insert: same rows, indexed rules
                    await self._record_rejects(indexed, base, pending)
        if keyless:
            await self._record_rejects(_INSERT_PLAIN, base, keyless)

    async def _record_rejects(
        self, statement: Any, base: Mapping[str, Any], items: Sequence[_Pending]
    ) -> None:
        """Send ``items`` in order, REJECT_SLICE rows or REJECT_SLICE_BYTES of payload at a time."""
        start = size = 0
        for i, item in enumerate(items):
            weight = len(item.payload or "") + len(item.earlier or "")
            if i > start and (i - start == REJECT_SLICE or size + weight > REJECT_SLICE_BYTES):
                await self._record_slice(statement, base, items[start:i])
                start, size = i, 0
            size += weight
        await self._record_slice(statement, base, items[start:])

    async def _record_slice(
        self,
        statement: Any,
        base: Mapping[str, Any],
        items: Sequence[_Pending],
        *,
        stage: int = 0,
    ) -> None:
        """One statement for ``items`` in one savepoint. Only an error raised for a payload value
        splits them in halves (order kept) and goes on; a single row that still fails is stored with
        its earlier payload, then without any (``stage`` 1 and 2). Anything else (a collision, the
        UTC guard) raises."""
        try:
            async with self.savepoint():
                await self.conn.execute(
                    statement,
                    {
                        **base,
                        "keys": [i.key for i in items],
                        "reasons": [i.reason for i in items],
                        "payloads": [
                            i.payload if stage == 0 else i.earlier if stage == 1 else None
                            for i in items
                        ],
                        "earlier": [i.earlier if stage == 0 else None for i in items],
                    },
                )
        except (DBAPIError, UnicodeEncodeError) as exc:
            if stage == 2 or not _is_payload_error(exc):
                raise
            if len(items) == 1:
                await self._record_slice(
                    statement, base, items, stage=1 if stage == 0 and items[0].earlier else 2
                )
                return
            mid = len(items) // 2
            await self._record_slice(statement, base, items[:mid], stage=stage)
            await self._record_slice(statement, base, items[mid:], stage=stage)


#: ``uow(actor)``: one transaction yielding a store. Contract: a gated lease (``LandingStore.job_gate``
#: / ``job_control`` with an owner) is renewed only when the unit ends through ``renew_gated_lease``
#: (``sql_unit_of_work`` calls it just before the commit). A custom unit of work must do the same, or
#: a worker writing pages back to back would never renew its lease (the heartbeat skips the locked row).
#: It should also call ``LEASE_RENEWED`` (if set) after a commit that renewed, with the age
#: ``renew_gated_lease`` returned: that commit is proof of the lease to the worker's fence; one that
#: does not just gives the worker no extra proof.
UnitOfWork = Callable[[str], AbstractAsyncContextManager[LandingStore]]


def sql_unit_of_work(engine: AsyncEngine) -> UnitOfWork:
    """``uow(actor)``: one transaction (UTC/ISO/actor applied) yielding a store; commits on exit."""

    @asynccontextmanager
    async def uow(actor: str) -> AsyncIterator[LandingStore]:
        async with transaction(engine, actor) as conn:
            yield LandingStore(conn)
            renewed_at = await renew_gated_lease(conn)  # end of the unit, before the commit
        # Committed: only now is the renewal proof (a commit that raises reports nothing).
        observer = LEASE_RENEWED.get()
        if renewed_at is not None and observer is not None:
            observer(time.monotonic() - renewed_at)

    return uow
