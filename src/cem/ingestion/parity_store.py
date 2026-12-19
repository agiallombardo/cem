"""Parity run SQL and the parity job executor.

The comparison runs INSIDE PostgreSQL so it scales to tens of millions of keys; Python never holds
a whole side. Every unit of work is its own short transaction, so a run is resumable and a cancel
is honoured between units. Two paths, chosen by the run's key map:

* Identity keys (``key_map`` NULL): a FULL OUTER JOIN of the two sides in key-range slices.
* Named key map (a Python function): left keys are streamed in keyset-paged batches, mapped in
  Python and loaded into ``landing.parity_pair`` (UNLOGGED scratch, unique right key per run: that
  index enforces a one-to-one map), one transaction per batch. Then three families of slices, all
  sharing ``landing.parity_slice`` (numbered from 0, ``RIGHT_FAMILY`` and ``UNMAPPED_FAMILY``):
  LEFT slices (ranges of the MAPPED right key: pairs joined to the right side, missing_right /
  hash_differs), RIGHT slices (ranges of the right key: right keys no pair points at, missing_left)
  and UNMAPPED slices (left-key ranges of the pairs the map gave no right key: missing_right). A
  left or right slice bounds BOTH the pairs (``parity_pair_right_uq`` range scan) and the right side
  to the same [lo, hi), so every slice reads only its own range of each side.

Slices are planned one at a time: each slice's transaction first finds its upper bound (the key
``slice_keys`` rows after its lower bound, on each source, the smallest of them), so no transaction
walks or counts a whole side, and a slice holds at most about ``slice_keys`` keys of either side.

Counts are per slice. A slice inserts its diffs AND its ``parity_slice`` row (left/right counts,
matched, missing, differing) in ONE statement, hence one snapshot: matched can never go negative and
concurrent writers cannot make a key count twice. The run's totals are the sums over its slices; a
resumed run skips ranges that already have a slice row and re-plans only the uncovered gaps. There
is no end-of-run recount.

Stored diffs are capped per run (``CEM_INGEST_PARITY_MAX_DIFFS``): a slice stores at most the room
left, and a run that finds more stops ``failed`` with ``truncated`` set (its counts are those of the
committed slices). Scratch pairs of an ended run are deleted in key batches across transactions
(``landing.purge_parity_pairs``), right after the run and by the daily maintenance sweep.

Only keys and hashes are read or written, never payload content. Failure text stored on a run is
value-free (see :func:`describe_failure`).

SQL is composed from module constants only (side SELECTs, a fixed column choice and ``:l_`` /
``:r_`` parameter-name prefixes); every value is a bind parameter, hence the S608 waiver below.
"""
# ruff: noqa: S608

from __future__ import annotations

import itertools
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from cem.config import get_settings
from cem.ingestion.errors import (
    IngestError,
    InvalidJobRequestError,
    ShadowNotReadyError,
    ShadowPurgedError,
)
from cem.ingestion.jobs import JobStore, record_control
from cem.ingestion.parity import KeyMap, get_key_map
from cem.ingestion.runner import (
    MAX_ERROR_LENGTH,
    MAX_SOURCE_KEY_LENGTH,
    RunResult,
    control_verdict,
    describe_db_error,
)
from cem.ingestion.store import (
    JobRow,
    LandingStore,
    UnitOfWork,
    is_utf8_encodable,
    mark_gated,
    sqlstate_of,
)
from cem.logging import error_fields

log = structlog.get_logger(__name__)

SLICE_KEYS = 250_000  # target keys per slice (one transaction each)
KEY_BATCH = 10_000  # left keys per transaction while loading the named key-map pairs
RIGHT_FAMILY = 1_000_000_000  # slice_no base of the right-side slices on the named path
UNMAPPED_FAMILY = 2_000_000_000  # slice_no base of the unmapped-pair slices on the named path
FAMILY_END = 2_147_483_647  # exclusive end of the last family (slice_no is an integer)
PAIR_UNIQUE_INDEX = "parity_pair_right_uq"
PAIR_PURGE_BATCH = 50_000  # pairs deleted per transaction when a run's scratch is cleared

_CREATE_RUN = text(
    "INSERT INTO landing.parity_run (job_id, left_source_system_id, left_entity, left_shadow_job_id, "
    "right_source_system_id, right_entity, right_shadow_job_id, compare_mode, key_map) "
    "VALUES (:job_id, :l_ssid, :l_entity, :l_shadow, :r_ssid, :r_entity, :r_shadow, :mode, :key_map) "
    "RETURNING parity_id"
)
_GET_RUN = text(
    "SELECT parity_id, left_source_system_id, left_entity, left_shadow_job_id, "
    "right_source_system_id, right_entity, right_shadow_job_id, compare_mode, key_map, status "
    "FROM landing.parity_run WHERE job_id = :job_id"
)
# FOR KEY SHARE: waits for an in-flight purge batch (which holds the job FOR UPDATE), then reads
# the committed row, so a purge that started is seen (shadow_purge_started_at) and refused.
_SIDE_JOBS = text(
    "SELECT job_id, kind, status, shadow_purged_at, shadow_purge_started_at "
    "FROM landing.ingest_job WHERE job_id = ANY(:ids) ORDER BY job_id FOR KEY SHARE"
)
_BEGIN_RUN = text(
    "UPDATE landing.parity_run SET started_at = now() WHERE parity_id = :parity_id "
    "AND status = 'running' "
    "AND NOT EXISTS (SELECT 1 FROM landing.parity_slice WHERE parity_id = :parity_id) "
    "AND NOT EXISTS (SELECT 1 FROM landing.parity_pair WHERE parity_id = :parity_id)"
)
_FINISH_RUN = text(
    "UPDATE landing.parity_run SET status = :status, finished_at = now(), matched = :matched, "
    "missing_left = :missing_left, missing_right = :missing_right, differing = :differing, "
    "error = :error WHERE parity_id = :parity_id AND status = 'running'"
)
_MARK_TRUNCATED = text(
    "UPDATE landing.parity_run SET truncated = true WHERE parity_id = :parity_id"
)
# Diffs found by the committed slices: all of them are stored, because the run stops at the first
# slice that overflows the cap.
_DIFF_TOTAL = text(
    "SELECT COALESCE(sum(missing_left + missing_right + differing), 0) "
    "FROM landing.parity_slice WHERE parity_id = :parity_id"
)
# The per-unit gate: FOR NO KEY UPDATE, held to commit (a reclaim SKIP LOCKs the row, a control
# request gives up on it). Zero rows = the job is no longer ours. A SELECT, so a gate per slice or
# batch writes no row version; the lease is renewed at the end of the unit, only when due (see
# cem.ingestion.store.renew_gated_lease: the heartbeat skips the locked row, so a unit-after-unit
# run would otherwise never be renewed).
_JOB_GATE = text(
    "SELECT status, lease_owner, control_request, control_requested_by FROM landing.ingest_job "
    "WHERE job_id = :job_id AND lease_owner = :owner AND status = 'running' FOR NO KEY UPDATE"
)
# SQLSTATE raised by landing.parity_refuse_purged_shadow (0005): a side's shadow purge started.
SHADOW_PURGED_SQLSTATE = "U0001"
_TOTALS = text(
    "SELECT COALESCE(sum(matched), 0), COALESCE(sum(missing_left), 0), "
    "COALESCE(sum(missing_right), 0), COALESCE(sum(differing), 0), "
    "COALESCE(sum(left_count), 0), COALESCE(sum(right_count), 0) "
    "FROM landing.parity_slice WHERE parity_id = :parity_id"
)
_DONE_SLICES = text(
    "SELECT lo_key, hi_key FROM landing.parity_slice WHERE parity_id = :parity_id "
    "AND slice_no >= :lo_no AND slice_no < :hi_no ORDER BY lo_key NULLS FIRST"
)
_NEXT_SLICE_NO = text(
    "SELECT COALESCE(max(slice_no) + 1, :lo_no) FROM landing.parity_slice WHERE parity_id = :parity_id "
    "AND slice_no >= :lo_no AND slice_no < :hi_no"
)
_INSERT_DIFF = "INSERT INTO landing.parity_diff (parity_id, diff_kind, left_key, right_key, left_hash, right_hash) "
_INSERT_SLICE = (
    "INSERT INTO landing.parity_slice (parity_id, slice_no, lo_key, hi_key, left_count, right_count, "
    "matched, missing_left, missing_right, differing) "
)

# The last loaded left key of a run: an index probe on the pair key (parity_id, left_key).
_PAIR_LAST_KEY = text("SELECT max(left_key) FROM landing.parity_pair WHERE parity_id = :parity_id")
# One keyset batch of a RUNNING run's pairs (a resume that found them stale); the pairs of an ended
# run go through landing.purge_parity_pairs instead.
_PAIR_DELETE_BATCH = text(
    "WITH d AS (DELETE FROM landing.parity_pair WHERE parity_id = :parity_id AND left_key IN ("
    "SELECT left_key FROM landing.parity_pair WHERE parity_id = :parity_id "
    "AND (CAST(:after AS text) IS NULL OR left_key > CAST(:after AS text)) "
    "ORDER BY left_key LIMIT :n) RETURNING left_key) SELECT count(*), max(left_key) FROM d"
)
_PAIR_PURGE = text(
    "SELECT deleted, parity_id, last_key FROM landing.purge_parity_pairs(:batch, :parity_id, :after_key)"
)
_PAIR_LOAD = text(
    "INSERT INTO landing.parity_pair (parity_id, left_key, right_key, left_hash) "
    "SELECT :parity_id, t.lk, t.rk, t.lh FROM unnest("
    "CAST(:lk AS text[]), CAST(:rk AS text[]), CAST(:lh AS bytea[])) AS t(lk, rk, lh)"
)
_PAIR_ANALYZE = text("ANALYZE landing.parity_pair")
# Mapped pairs keyed by their RIGHT key (parity_pair_right_uq), and unmapped pairs by their left key
# (parity_pair_unmapped_idx): the key spaces the named path slices.
_PAIR_MAPPED_SQL = (
    "SELECT right_key AS k, left_hash AS h FROM landing.parity_pair "
    "WHERE parity_id = :parity_id AND right_key IS NOT NULL"
)
_PAIR_UNMAPPED_SQL = (
    "SELECT left_key AS k, left_hash AS h FROM landing.parity_pair "
    "WHERE parity_id = :parity_id AND right_key IS NULL"
)

# Every pair of a run by its left key: what a resume checks against the left side.
_PAIR_LEFT_SQL = (
    "SELECT left_key AS k, left_hash AS h FROM landing.parity_pair WHERE parity_id = :parity_id"
)

Range = tuple[str | None, str | None]  # [lo, hi); None = unbounded


class ParityFailure(Exception):
    """A parity run cannot complete. The message is fixed text (never a key or a value): it is
    stored on the run and the job."""


class ParityDiffCapError(ParityFailure):
    """The run found more differences than ``CEM_INGEST_PARITY_MAX_DIFFS``: it stops, truncated."""


@dataclass(frozen=True, slots=True)
class Side:
    source_system_id: int
    entity: str
    shadow_job_id: int | None = None  # None = that feed's current landing state


@dataclass(frozen=True, slots=True)
class ParityRunRow:
    parity_id: int
    left: Side
    right: Side
    compare_mode: str
    key_map: str | None
    status: str = "running"


@dataclass(frozen=True, slots=True)
class Counts:
    matched: int
    missing_left: int
    missing_right: int
    differing: int
    left_total: int
    right_total: int


def describe_failure(exc: BaseException) -> str:
    """Value-free failure reason: a fixed message for our own failures, the shared
    ``describe_db_error`` text for database errors (SQLSTATE class 22 drops the server message;
    never DETAIL, SQL, parameters or ``str(orig)``), the class name for anything else (an
    arbitrary exception text may quote a key)."""
    if isinstance(exc, ParityFailure | IngestError):
        return f"{type(exc).__name__}: {' '.join(str(exc).split())}"[:MAX_ERROR_LENGTH]
    db_text = describe_db_error(exc)
    if db_text is not None:
        return db_text
    return f"{type(exc).__name__}: parity run failed"


def _side_sql(side: Side, prefix: str, mode: str) -> tuple[str, dict[str, Any]]:
    """SELECT of one side as (k, h) plus its bind parameters (names prefixed ``l_`` / ``r_``)."""
    if side.shadow_job_id is None:
        sql = (
            "SELECT source_key AS k, payload_hash AS h FROM landing.source_record_current "
            f"WHERE source_system_id = :{prefix}ssid AND entity = :{prefix}entity AND NOT is_deleted"
        )
        return sql, {f"{prefix}ssid": side.source_system_id, f"{prefix}entity": side.entity}
    column = "projection_hash" if mode == "projection_hash" else "payload_hash"
    sql = (
        f"SELECT source_key AS k, {column} AS h FROM landing.shadow_record "
        f"WHERE job_id = :{prefix}job AND NOT is_deleted"
    )
    return sql, {f"{prefix}job": side.shadow_job_id}


def _range_clauses(lo: str | None, hi: str | None, column: str = "k") -> list[str]:
    clauses: list[str] = []
    if lo is not None:
        clauses.append(f"{column} >= :lo")
    if hi is not None:
        clauses.append(f"{column} < :hi")
    return clauses


def _range_sql(lo: str | None, hi: str | None) -> str:
    clauses = _range_clauses(lo, hi)
    return " WHERE " + " AND ".join(clauses) if clauses else ""


def uncovered(done: Sequence[Range]) -> list[Range]:
    """The parts of the key space no done slice covers. ``done`` are disjoint ranges ordered by
    ``lo`` (NULL first), as the database sorts them; only equality of boundaries is compared, so
    this is independent of the database collation."""
    if not done:
        return [(None, None)]
    gaps: list[Range] = []
    first_lo = done[0][0]
    if first_lo is not None:
        gaps.append((None, first_lo))
    for (_, prev_hi), (next_lo, _) in itertools.pairwise(done):
        if prev_hi is not None and prev_hi != next_lo:
            gaps.append((prev_hi, next_lo))
    last_hi = done[-1][1]
    if last_hi is not None:
        gaps.append((last_hi, None))
    return gaps


class ParityStore:
    def __init__(self, conn: AsyncConnection) -> None:
        self.conn = conn

    # ---- run row -----------------------------------------------------------------------------

    async def create_run(
        self, job_id: int, left: Side, right: Side, compare_mode: str, key_map: str | None
    ) -> int:
        """Insert the run row. The database trigger refuses a shadow side whose purge started
        (waiting for an in-flight purge call first): that refusal is ``ShadowPurgedError``."""
        try:
            result = await self.conn.execute(
                _CREATE_RUN,
                {
                    "job_id": job_id,
                    "l_ssid": left.source_system_id,
                    "l_entity": left.entity,
                    "l_shadow": left.shadow_job_id,
                    "r_ssid": right.source_system_id,
                    "r_entity": right.entity,
                    "r_shadow": right.shadow_job_id,
                    "mode": compare_mode,
                    "key_map": key_map,
                },
            )
        except DBAPIError as exc:
            if sqlstate_of(exc) == SHADOW_PURGED_SQLSTATE:
                raise ShadowPurgedError(
                    "a shadow side was purged (retention) while the run was being created; "
                    "run a new shadow job to compare against"
                ) from exc
            raise
        return int(result.scalar_one())

    async def get_run(self, job_id: int) -> ParityRunRow | None:
        row = (await self.conn.execute(_GET_RUN, {"job_id": job_id})).mappings().first()
        if row is None:
            return None
        return ParityRunRow(
            row["parity_id"],
            Side(row["left_source_system_id"], row["left_entity"], row["left_shadow_job_id"]),
            Side(row["right_source_system_id"], row["right_entity"], row["right_shadow_job_id"]),
            row["compare_mode"],
            row["key_map"],
            row["status"],
        )

    async def begin_run(self, parity_id: int) -> None:
        """Stamp started_at when the worker really begins (not on a resume of a started run)."""
        await self.conn.execute(_BEGIN_RUN, {"parity_id": parity_id})

    async def finish_run(
        self,
        parity_id: int,
        *,
        status: str,
        counts: Counts | None = None,
        error: str | None = None,
        strict: bool = True,
    ) -> None:
        """Close the run. It matches only a run that is still 'running'. With ``strict`` (the default) a run
        that was not running (closed by someone else, e.g. a forged UPDATE) raises ``ParityFailure`` with a
        fixed message, so the job fails instead of ending 'succeeded' over a result it did not write; the
        failure and cancel paths pass ``strict=False``: they close what is open and leave a closed run alone."""
        result = await self.conn.execute(
            _FINISH_RUN,
            {
                "parity_id": parity_id,
                "status": status,
                "matched": counts.matched if counts else 0,
                "missing_left": counts.missing_left if counts else 0,
                "missing_right": counts.missing_right if counts else 0,
                "differing": counts.differing if counts else 0,
                "error": error,
            },
        )
        if strict and result.rowcount != 1:
            raise ParityFailure(
                "the parity run was not running when it finished; its result was not written"
            )

    async def totals(self, parity_id: int) -> Counts:
        """The run's totals: sums over its committed slices (each counted in its own snapshot)."""
        row = (await self.conn.execute(_TOTALS, {"parity_id": parity_id})).one()
        matched, missing_left, missing_right, differing, left_total, right_total = (
            int(v) for v in row
        )
        return Counts(matched, missing_left, missing_right, differing, left_total, right_total)

    async def job_gate(self, job_id: int, owner: str) -> tuple[str, str | None]:
        """('continue' | 'cancel' | 'lost', requested_by). Row-locks the job until the transaction
        ends (a reclaim skips it while this unit runs; it cannot take the job mid-unit) and marks it
        for the end-of-unit lease renewal (when due). No row = not ours = 'lost'.
        Parity cannot be paused: a pause request is ignored (the API refuses it)."""
        row = (await self.conn.execute(_JOB_GATE, {"job_id": job_id, "owner": owner})).one_or_none()
        if row is None:
            return "lost", None
        mark_gated(self.conn, job_id, owner)  # lease renewed before commit, when due
        verdict = control_verdict(str(row[0]), row[1], owner, row[2])
        return ("continue" if verdict == "pause" else verdict), row[3]

    # ---- sides -------------------------------------------------------------------------------

    async def assert_sides_usable(self, run: ParityRunRow) -> None:
        """Refuse a shadow side that has not succeeded or was purged, two equal shadow sides, and
        projection mode against records with no projection."""
        shadows = [s.shadow_job_id for s in (run.left, run.right) if s.shadow_job_id is not None]
        if len(shadows) == 2 and shadows[0] == shadows[1]:
            raise InvalidJobRequestError("left and right must be different shadow jobs")
        if shadows:
            rows = (await self.conn.execute(_SIDE_JOBS, {"ids": shadows})).all()
            if len(rows) != len(set(shadows)):
                raise ParityFailure("a shadow side is not a job")
            for job_id, kind, status, purged_at, purge_started_at in rows:
                if kind != "shadow":
                    raise ParityFailure(f"job {job_id} is not a shadow job")
                if status != "succeeded":
                    raise ShadowNotReadyError(f"shadow job {job_id} has not succeeded")
                if purged_at is not None or purge_started_at is not None:
                    raise ShadowPurgedError(f"shadow job {job_id} was purged: its hashes are gone")
        if run.compare_mode == "projection_hash":
            for side in (run.left, run.right):
                if side.shadow_job_id is None:
                    raise ParityFailure("projection_hash needs both sides to be shadow jobs")
                missing = await self.conn.execute(
                    text(
                        "SELECT 1 FROM landing.shadow_record WHERE job_id = :job AND NOT is_deleted "
                        "AND projection_hash IS NULL LIMIT 1"
                    ),
                    {"job": side.shadow_job_id},
                )
                if missing.first() is not None:
                    raise ParityFailure(
                        "a shadow record has no projection hash: the loader declares no parity_projection"
                    )

    # ---- planning ----------------------------------------------------------------------------

    async def done_ranges(self, parity_id: int, lo_no: int, hi_no: int) -> list[Range]:
        rows = await self.conn.execute(
            _DONE_SLICES, {"parity_id": parity_id, "lo_no": lo_no, "hi_no": hi_no}
        )
        return [(r[0], r[1]) for r in rows]

    async def next_slice_no(self, parity_id: int, lo_no: int, hi_no: int) -> int:
        row = await self.conn.execute(
            _NEXT_SLICE_NO, {"parity_id": parity_id, "lo_no": lo_no, "hi_no": hi_no}
        )
        return int(row.scalar_one())

    async def next_bound(
        self,
        sources: Sequence[tuple[str, dict[str, Any]]],
        lo: str | None,
        hi: str | None,
        slice_keys: int,
    ) -> str | None:
        """The upper bound of the slice starting at ``lo`` inside [lo, hi): on each of ``sources``
        (a (k, h) SELECT and its parameters) the key ``slice_keys`` - 1 rows after ``lo`` (an index
        range scan of that many keys), the smallest of them (compared by the database, in its
        collation). None = every source has fewer keys left before ``hi``: the slice runs to ``hi``.
        The bound is always above ``lo`` (keys are unique per source and the offset is >= 1)."""
        clauses = _range_clauses(lo, hi)
        cond = " WHERE " + " AND ".join(clauses) if clauses else ""
        params: dict[str, Any] = {"off": max(slice_keys, 2) - 1, "lo": lo, "hi": hi}
        probes: list[str] = []
        for sql, source_params in sources:
            probes.append(f"(SELECT k FROM ({sql}) s{cond} ORDER BY k OFFSET :off LIMIT 1)")
            params.update(source_params)
        row = (
            await self.conn.execute(text(f"SELECT LEAST({', '.join(probes)})"), params)
        ).scalar_one()
        return None if row is None else str(row)

    async def diff_total(self, parity_id: int) -> int:
        return int((await self.conn.execute(_DIFF_TOTAL, {"parity_id": parity_id})).scalar_one())

    async def mark_truncated(self, parity_id: int) -> None:
        await self.conn.execute(_MARK_TRUNCATED, {"parity_id": parity_id})

    def left_source(self, run: ParityRunRow) -> tuple[str, dict[str, Any]]:
        return _side_sql(run.left, "l_", run.compare_mode)

    def right_source(self, run: ParityRunRow) -> tuple[str, dict[str, Any]]:
        return _side_sql(run.right, "r_", run.compare_mode)

    @staticmethod
    def mapped_pair_source(run: ParityRunRow) -> tuple[str, dict[str, Any]]:
        return _PAIR_MAPPED_SQL, {"parity_id": run.parity_id}

    @staticmethod
    def unmapped_pair_source(run: ParityRunRow) -> tuple[str, dict[str, Any]]:
        return _PAIR_UNMAPPED_SQL, {"parity_id": run.parity_id}

    # ---- identity path -----------------------------------------------------------------------

    async def compare_slice(
        self, run: ParityRunRow, slice_no: int, lo: str | None, hi: str | None, room: int
    ) -> None:
        """Diff one key range [lo, hi) of both sides AND record its counts: one statement, so one
        snapshot, and (with the caller's transaction) diffs and slice row commit together. At most
        ``room`` diffs are stored; the counts count them all."""
        lsql, lparams = self.left_source(run)
        rsql, rparams = self.right_source(run)
        where = _range_sql(lo, hi)
        stmt = text(
            f"WITH l AS MATERIALIZED (SELECT k, h FROM ({lsql}) s{where}), "
            f"r AS MATERIALIZED (SELECT k, h FROM ({rsql}) s{where}), "
            "j AS MATERIALIZED (SELECT l.k AS lk, r.k AS rk, l.h AS lh, r.h AS rh "
            "FROM l FULL OUTER JOIN r ON l.k = r.k), "
            "ins AS (" + _INSERT_DIFF + "SELECT :parity_id, "
            "CASE WHEN rk IS NULL THEN 'missing_right' WHEN lk IS NULL THEN 'missing_left' "
            "ELSE 'hash_differs' END, lk, rk, lh, rh FROM j "
            "WHERE lk IS NULL OR rk IS NULL OR lh <> rh LIMIT :room RETURNING 1) "
            + _INSERT_SLICE
            + "SELECT :parity_id, :slice_no, CAST(:lo AS text), CAST(:hi AS text), "
            "count(lk), count(rk), "
            "count(*) FILTER (WHERE lk IS NOT NULL AND rk IS NOT NULL AND NOT COALESCE(lh <> rh, false)), "
            "count(*) FILTER (WHERE lk IS NULL), count(*) FILTER (WHERE rk IS NULL), "
            "count(*) FILTER (WHERE lk IS NOT NULL AND rk IS NOT NULL AND COALESCE(lh <> rh, false)) "
            "FROM j"
        )
        await self.conn.execute(
            stmt,
            {
                **lparams,
                **rparams,
                "parity_id": run.parity_id,
                "slice_no": slice_no,
                "lo": lo,
                "hi": hi,
                "room": room,
            },
        )

    # ---- named key map path ------------------------------------------------------------------

    async def last_pair_key(self, parity_id: int) -> str | None:
        """The largest left key already loaded as a pair (None = no pairs): where a resume goes on."""
        row = (await self.conn.execute(_PAIR_LAST_KEY, {"parity_id": parity_id})).scalar_one()
        return None if row is None else str(row)

    def loaded_left_source(self, run: ParityRunRow, last: str) -> tuple[str, dict[str, Any]]:
        """The left side up to ``last`` (the keys that must already be pairs), as a (k, h) source."""
        sql, params = self.left_source(run)
        return (
            f"SELECT k, h FROM ({sql}) s WHERE k <= CAST(:last AS text)",
            {**params, "last": last},
        )

    @staticmethod
    def pair_left_source(run: ParityRunRow) -> tuple[str, dict[str, Any]]:
        return _PAIR_LEFT_SQL, {"parity_id": run.parity_id}

    async def pairs_cover_left(
        self, run: ParityRunRow, last: str, lo: str | None, hi: str | None
    ) -> bool:
        """True when [lo, hi) holds exactly the same KEYS as pairs and as left keys up to ``last``
        (keys only; the hashes are not compared). One statement over two materialised ranges, so one
        snapshot, bounded like a slice."""
        lsql, lparams = self.loaded_left_source(run, last)
        psql, pparams = self.pair_left_source(run)
        where = _range_sql(lo, hi)
        stmt = text(
            f"WITH l AS MATERIALIZED (SELECT k FROM ({lsql}) s{where}), "
            f"p AS MATERIALIZED (SELECT k FROM ({psql}) s{where}) "
            "SELECT NOT EXISTS (SELECT 1 FROM l FULL OUTER JOIN p ON l.k = p.k "
            "WHERE l.k IS NULL OR p.k IS NULL)"
        )
        return bool(
            (await self.conn.execute(stmt, {**lparams, **pparams, "lo": lo, "hi": hi})).scalar_one()
        )

    async def delete_pair_batch(
        self, parity_id: int, after: str | None, n: int
    ) -> tuple[int, str | None]:
        """Delete the next ``n`` pairs of a run after left key ``after``: (deleted, last key)."""
        row = (
            await self.conn.execute(
                _PAIR_DELETE_BATCH, {"parity_id": parity_id, "after": after, "n": n}
            )
        ).one()
        return int(row[0]), row[1]

    async def purge_pairs_batch(
        self, parity_id: int, after: str | None, n: int
    ) -> tuple[int, int | None, str | None]:
        """One call of ``landing.purge_parity_pairs`` for an ENDED run (a running run keeps them)."""
        row = (
            await self.conn.execute(
                _PAIR_PURGE, {"batch": n, "parity_id": parity_id, "after_key": after}
            )
        ).one()
        return int(row[0]), row[1], row[2]

    async def analyze_pairs(self) -> None:
        await self.conn.execute(_PAIR_ANALYZE)

    async def left_page(
        self, run: ParityRunRow, after: str | None, n: int
    ) -> list[tuple[str, bytes]]:
        sql, params = self.left_source(run)
        rows = await self.conn.execute(
            text(
                f"SELECT k, h FROM ({sql}) s WHERE (CAST(:after AS text) IS NULL OR k > :after) "
                "ORDER BY k LIMIT :n"
            ),
            {**params, "after": after, "n": n},
        )
        return [(str(r[0]), bytes(r[1])) for r in rows]

    async def load_pair_batch(
        self, parity_id: int, page: Sequence[tuple[str, bytes]], key_map: KeyMap
    ) -> None:
        """Map one batch of left keys and insert the pairs. The unique right-key index refuses a
        map that is not one-to-one (the caller turns that into a fixed failure)."""
        mapped: list[str | None] = []
        for key, _ in page:
            try:
                right_key = key_map(key)
            except Exception as exc:
                raise ParityFailure(f"the key map function raised {type(exc).__name__}") from None
            if right_key is not None and not isinstance(right_key, str):
                raise ParityFailure("the key map function returned a non-string key")
            if right_key is not None and not (
                right_key.strip()
                and len(right_key) <= MAX_SOURCE_KEY_LENGTH
                and "\x00" not in right_key
                and is_utf8_encodable(right_key)
            ):
                # The same rules prepare_row applies to a source key: a value the pair table (or the
                # driver) cannot take would otherwise surface as an opaque database error.
                raise ParityFailure("the key map function returned an invalid key")
            mapped.append(right_key)
        await self.conn.execute(
            _PAIR_LOAD,
            {
                "parity_id": parity_id,
                "lk": [k for k, _ in page],
                "rk": mapped,
                "lh": [h for _, h in page],
            },
        )

    async def compare_left_slice(
        self, run: ParityRunRow, slice_no: int, lo: str | None, hi: str | None, room: int
    ) -> None:
        """Named path, MAPPED right-key range [lo, hi): pairs joined to the right side
        (missing_right, hash_differs), with the slice row, in one statement. Both the pairs and the
        right side are bounded to [lo, hi), so each is one index range scan."""
        rsql, rparams = self.right_source(run)
        extra = "".join(f" AND {c}" for c in _range_clauses(lo, hi, "right_key"))
        where = _range_sql(lo, hi)
        stmt = text(
            "WITH p AS MATERIALIZED (SELECT left_key AS lk, right_key AS pk, left_hash AS lh "
            "FROM landing.parity_pair WHERE parity_id = :parity_id AND right_key IS NOT NULL"
            f"{extra}), r AS MATERIALIZED (SELECT k, h FROM ({rsql}) s{where}), "
            "j AS MATERIALIZED (SELECT p.lk AS lk, r.k AS rk, p.lh AS lh, r.h AS rh "
            "FROM p LEFT JOIN r ON r.k = p.pk), "
            "ins AS (" + _INSERT_DIFF + "SELECT :parity_id, "
            "CASE WHEN rk IS NULL THEN 'missing_right' ELSE 'hash_differs' END, lk, rk, lh, rh "
            "FROM j WHERE rk IS NULL OR lh <> rh LIMIT :room RETURNING 1) "
            + _INSERT_SLICE
            + "SELECT :parity_id, :slice_no, CAST(:lo AS text), CAST(:hi AS text), count(*), 0, "
            "count(*) FILTER (WHERE rk IS NOT NULL AND NOT COALESCE(lh <> rh, false)), 0, "
            "count(*) FILTER (WHERE rk IS NULL), "
            "count(*) FILTER (WHERE rk IS NOT NULL AND COALESCE(lh <> rh, false)) FROM j"
        )
        await self.conn.execute(
            stmt,
            {
                **rparams, "parity_id": run.parity_id, "slice_no": slice_no, "lo": lo, "hi": hi,
                "room": room,
            },
        )  # fmt: skip

    async def compare_right_slice(
        self, run: ParityRunRow, slice_no: int, lo: str | None, hi: str | None, room: int
    ) -> None:
        """Named path, right key range [lo, hi): right keys no pair points at (missing_left). The
        pairs are bounded to the same range of their right key."""
        rsql, rparams = self.right_source(run)
        where = _range_sql(lo, hi)
        extra = "".join(f" AND {c}" for c in _range_clauses(lo, hi, "p.right_key"))
        stmt = text(
            f"WITH r AS MATERIALIZED (SELECT k, h FROM ({rsql}) s{where}), "
            "j AS MATERIALIZED (SELECT r.k AS rk, r.h AS rh, (p.right_key IS NULL) AS missing "
            "FROM r LEFT JOIN landing.parity_pair p "
            f"ON p.parity_id = :parity_id AND p.right_key = r.k{extra}), "
            "ins AS (" + _INSERT_DIFF + "SELECT :parity_id, 'missing_left', NULL, rk, NULL, rh "
            "FROM j WHERE missing LIMIT :room RETURNING 1) "
            + _INSERT_SLICE
            + "SELECT :parity_id, :slice_no, CAST(:lo AS text), CAST(:hi AS text), 0, count(*), 0, "
            "count(*) FILTER (WHERE missing), 0, 0 FROM j"
        )
        await self.conn.execute(
            stmt,
            {
                **rparams, "parity_id": run.parity_id, "slice_no": slice_no, "lo": lo, "hi": hi,
                "room": room,
            },
        )  # fmt: skip

    async def compare_unmapped_slice(
        self, run: ParityRunRow, slice_no: int, lo: str | None, hi: str | None, room: int
    ) -> None:
        """Named path, left-key range [lo, hi) of the pairs the map gave no right key: every one is
        missing_right (``parity_pair_unmapped_idx`` range scan)."""
        extra = "".join(f" AND {c}" for c in _range_clauses(lo, hi, "left_key"))
        stmt = text(
            "WITH p AS MATERIALIZED (SELECT left_key AS lk, left_hash AS lh FROM landing.parity_pair "
            f"WHERE parity_id = :parity_id AND right_key IS NULL{extra}), "
            "ins AS (" + _INSERT_DIFF + "SELECT :parity_id, 'missing_right', lk, NULL, lh, NULL "
            "FROM p LIMIT :room RETURNING 1) "
            + _INSERT_SLICE
            + "SELECT :parity_id, :slice_no, CAST(:lo AS text), CAST(:hi AS text), count(*), 0, 0, "
            "0, count(*), 0 FROM p"
        )
        await self.conn.execute(
            stmt,
            {"parity_id": run.parity_id, "slice_no": slice_no, "lo": lo, "hi": hi, "room": room},
        )


# ---- executor --------------------------------------------------------------------------------

SliceFn = Callable[[ParityStore, int, str | None, str | None, int], Awaitable[None]]
SourcesFn = Callable[[ParityStore], Sequence[tuple[str, dict[str, Any]]]]

#: The failures that are deliberate refusals of this run's configuration (missing key map, no
#: projection, purged or unfinished shadow, a map that is not one-to-one, the diff cap): retrying
#: cannot help, so the run and the job are closed. Anything else (a dropped connection, a deadlock,
#: a statement timeout) is transient: the job is retried and resumes from the committed slices.
_DELIBERATE = (ParityFailure, IngestError)


def _stopped(status: str) -> RunResult:
    return RunResult(None, status, 0, 0, 0, None, None, retryable=False)


async def _gate(
    store: LandingStore, ps: ParityStore, job: JobRow, owner: str, parity_id: int
) -> str:
    """Between units: honour a cancel (run closed failed 'cancelled by operator', job cancelled) or
    stop on a lost lease without writing anything. Returns 'continue' | 'cancelled' | 'lost'.
    Who cancelled is in the control log only: the run's error text is served to read-scope callers."""
    verdict, requester = await ps.job_gate(job.job_id, owner)
    if verdict == "continue":
        return "continue"
    if verdict == "lost":
        return "lost"
    # The operator's cancel request is applied now: log it (actor = who asked) before it is cleared.
    await record_control(ps.conn, job.job_id, "cancel", "honoured", requester or "unknown")
    await ps.finish_run(parity_id, status="failed", error="cancelled by operator", strict=False)
    await store.end_job(job.job_id, owner, "cancelled", None)
    return "cancelled"


async def _run_family(
    unit_of_work: UnitOfWork,
    actor: str,
    job: JobRow,
    owner: str,
    parity_id: int,
    family: tuple[int, int],
    sources: SourcesFn,
    do_slice: SliceFn,
    slice_keys: int,
    max_diffs: int,
) -> str:
    """Run (or resume) one family of slices (slice numbers in [family[0], family[1])): the gaps left
    by committed slices, re-planned afresh (a resume never depends on an earlier plan, which live
    data may have shifted), one transaction per slice: gate first (cancel / lost), then the slice's
    upper bound, then the slice. 'continue' = the family is done. Raises ``ParityDiffCapError`` after
    committing the slice that took the run past ``max_diffs`` (the run is marked truncated)."""
    lo_no, hi_no = family
    async with unit_of_work(actor) as store:  # a small read of the run's own slice rows
        ps = ParityStore(store.conn)
        gaps = uncovered(await ps.done_ranges(parity_id, lo_no, hi_no))
        number = await ps.next_slice_no(parity_id, lo_no, hi_no)
    for gap_lo, gap_hi in gaps:
        lo = gap_lo
        while True:
            if number >= hi_no:
                raise ParityFailure("a parity run has more slices than its numbering allows")
            async with unit_of_work(actor) as store:
                ps = ParityStore(store.conn)
                verdict = await _gate(store, ps, job, owner, parity_id)
                if verdict != "continue":
                    return verdict
                bound = await ps.next_bound(sources(ps), lo, gap_hi, slice_keys)
                hi = bound if bound is not None else gap_hi
                stored = await ps.diff_total(parity_id)
                await do_slice(ps, number, lo, hi, max(max_diffs - stored, 0))
                truncated = await ps.diff_total(parity_id) > max_diffs
                if truncated:
                    await ps.mark_truncated(parity_id)
            number += 1
            if truncated:
                raise ParityDiffCapError(
                    f"the run found more than {max_diffs} differences (CEM_INGEST_PARITY_MAX_DIFFS); "
                    "the stored diffs are truncated"
                )
            if bound is None:
                break
            lo = bound
    return "continue"


async def _clear_stale_pairs(
    unit_of_work: UnitOfWork, actor: str, job: JobRow, owner: str, parity_id: int, batch: int
) -> str:
    """Delete a running run's pairs in key batches, one gated transaction each."""
    after: str | None = None
    while True:
        async with unit_of_work(actor) as store:
            ps = ParityStore(store.conn)
            verdict = await _gate(store, ps, job, owner, parity_id)
            if verdict != "continue":
                return verdict
            deleted, last = await ps.delete_pair_batch(parity_id, after, batch)
        if deleted < batch or last is None:
            return "continue"
        after = last


async def _verify_pairs(
    unit_of_work: UnitOfWork,
    actor: str,
    job: JobRow,
    owner: str,
    run: ParityRunRow,
    last: str,
    slice_keys: int,
) -> str:
    """Check, range by range, that the pairs a resume found are the left keys up to ``last``.

    A crash empties the UNLOGGED pair table whole, which any count notices; what a count cannot
    tell is a pair lost some other way together with a key that vanished (or one inserted and one
    deleted) while the run was paused. So each range compares the KEYS of both sides in one
    statement; what is proved is the same keys and nothing about the hashes: a resumed run compares
    the LEFT hashes as they were when the pairs were loaded (``parity_pair.left_hash``), so a left
    payload that changed since is compared with its old hash. Each
    range [lo, hi) is bounded like a slice (``slice_keys`` keys of the smaller source) and is its
    own gated transaction, so a cancel or a lost lease is honoured between ranges and no transaction
    counts a whole side. Returns 'intact' | 'stale' | the gate's 'cancelled' / 'lost'."""
    lo: str | None = None
    while True:
        async with unit_of_work(actor) as store:
            ps = ParityStore(store.conn)
            verdict = await _gate(store, ps, job, owner, run.parity_id)
            if verdict != "continue":
                return verdict
            hi = await ps.next_bound(
                [ps.loaded_left_source(run, last), ps.pair_left_source(run)], lo, None, slice_keys
            )
            if not await ps.pairs_cover_left(run, last, lo, hi):
                return "stale"
        if hi is None:
            return "intact"
        lo = hi


async def _load_pairs(
    unit_of_work: UnitOfWork,
    actor: str,
    job: JobRow,
    owner: str,
    run: ParityRunRow,
    key_map: KeyMap,
    key_batch: int,
    slice_keys: int = SLICE_KEYS,
) -> str:
    """Load (key, mapped key, hash) pairs, one transaction per batch, after the last loaded key.
    On a resume the pairs found are first verified against the left keys up to that last key, in
    key ranges of ``slice_keys`` (:func:`_verify_pairs`); pairs the UNLOGGED table lost in a crash
    are discarded (in key batches) and the load starts again."""
    async with unit_of_work(actor) as store:  # an index probe
        after = await ParityStore(store.conn).last_pair_key(run.parity_id)
    if after is not None:
        # Statistics first: with none, the verification's bound probes plan a bitmap scan and an
        # external sort of every remaining pair (measured quadratic over a big run).
        async with unit_of_work(actor) as store:
            await ParityStore(store.conn).analyze_pairs()
        state = await _verify_pairs(unit_of_work, actor, job, owner, run, after, slice_keys)
        if state not in ("intact", "stale"):
            return state
        if state == "stale":
            verdict = await _clear_stale_pairs(
                unit_of_work, actor, job, owner, run.parity_id, PAIR_PURGE_BATCH
            )
            if verdict != "continue":
                return verdict
            after = None
    while True:
        try:
            async with unit_of_work(actor) as store:
                ps = ParityStore(store.conn)
                verdict = await _gate(store, ps, job, owner, run.parity_id)
                if verdict != "continue":
                    return verdict
                page = await ps.left_page(run, after, key_batch)
                if not page:
                    return "continue"
                await ps.load_pair_batch(run.parity_id, page, key_map)
                after = page[-1][0]
        except IntegrityError as exc:
            diag = getattr(exc.orig, "diag", None)
            if getattr(diag, "constraint_name", None) == PAIR_UNIQUE_INDEX:
                raise ParityFailure("key map is not one-to-one") from None
            raise


async def purge_run_pairs(
    unit_of_work: UnitOfWork, actor: str, parity_id: int, batch: int = PAIR_PURGE_BATCH
) -> int:
    """Delete the scratch pairs of one ENDED run in key batches, one transaction per batch
    (``landing.purge_parity_pairs`` refuses a running run). Best effort: on an error the rest is
    left to the daily maintenance sweep. Returns the pairs deleted."""
    total = 0
    after: str | None = None
    try:
        while True:
            async with unit_of_work(actor) as store:
                deleted, got, last = await ParityStore(store.conn).purge_pairs_batch(
                    parity_id, after, batch
                )
            total += deleted
            if got is None or last is None:
                return total
            after = last
    except Exception as exc:
        log.warning(
            "parity_pairs_purge_deferred",
            parity_id=parity_id,
            rows_purged=total,
            **error_fields(exc, error_code="parity_pairs_purge_failed"),
        )
        return total


async def _execute(
    job: JobRow,
    unit_of_work: UnitOfWork,
    actor: str,
    owner: str,
    slice_keys: int,
    key_batch: int,
    max_diffs: int,
) -> tuple[str, Counts | None, ParityRunRow]:
    """Run (or resume) the comparison. Returns ('succeeded', counts, run) or ('cancelled' | 'lost',
    None, run)."""
    async with unit_of_work(actor) as store:
        ps = ParityStore(store.conn)
        run = await ps.get_run(job.job_id)
        if run is None:
            raise ParityFailure("parity job has no parity_run row")
        if run.status != "running":
            raise ParityFailure("the parity run is already closed")
        verdict = await _gate(store, ps, job, owner, run.parity_id)
        if verdict != "continue":
            return verdict, None, run
        key_map = None
        if run.key_map:
            try:
                key_map = get_key_map(run.key_map)
            except KeyError:
                raise ParityFailure("the key map is not registered in this worker") from None
        await ps.assert_sides_usable(run)
        await ps.begin_run(run.parity_id)

    async def family(fam: tuple[int, int], sources: SourcesFn, do_slice: SliceFn) -> str:
        return await _run_family(
            unit_of_work, actor, job, owner, run.parity_id, fam, sources, do_slice,
            slice_keys, max_diffs,
        )  # fmt: skip

    if key_map is None:

        async def identity(
            ps: ParityStore, no: int, lo: str | None, hi: str | None, room: int
        ) -> None:
            await ps.compare_slice(run, no, lo, hi, room)

        outcome = await family(
            (0, RIGHT_FAMILY), lambda ps: [ps.left_source(run), ps.right_source(run)], identity
        )
        if outcome != "continue":
            return outcome, None, run
    else:
        outcome = await _load_pairs(
            unit_of_work, actor, job, owner, run, key_map, key_batch, slice_keys
        )
        if outcome != "continue":
            return outcome, None, run
        async with unit_of_work(actor) as store:
            await ParityStore(store.conn).analyze_pairs()

        async def left(ps: ParityStore, no: int, lo: str | None, hi: str | None, room: int) -> None:
            await ps.compare_left_slice(run, no, lo, hi, room)

        async def right(
            ps: ParityStore, no: int, lo: str | None, hi: str | None, room: int
        ) -> None:
            await ps.compare_right_slice(run, no, lo, hi, room)

        async def unmapped(
            ps: ParityStore, no: int, lo: str | None, hi: str | None, room: int
        ) -> None:
            await ps.compare_unmapped_slice(run, no, lo, hi, room)

        # Left and right slices walk the same key space (the right key): each bound is the
        # smaller of the mapped pairs' and the right side's.
        both: SourcesFn = lambda ps: [ps.mapped_pair_source(run), ps.right_source(run)]  # noqa: E731
        for fam, sources, do_slice in (
            ((0, RIGHT_FAMILY), both, left),
            ((RIGHT_FAMILY, UNMAPPED_FAMILY), both, right),
            ((UNMAPPED_FAMILY, FAMILY_END), lambda ps: [ps.unmapped_pair_source(run)], unmapped),
        ):
            outcome = await family(fam, sources, do_slice)
            if outcome != "continue":
                return outcome, None, run

    async with unit_of_work(actor) as store:  # finish: totals are the sums over the slices
        ps = ParityStore(store.conn)
        verdict = await _gate(store, ps, job, owner, run.parity_id)
        if verdict != "continue":
            return verdict, None, run
        counts = await ps.totals(run.parity_id)
        await ps.finish_run(run.parity_id, status="completed", counts=counts)
        await store.end_job(job.job_id, owner, "succeeded", None)
    return "succeeded", counts, run


async def run_parity(
    job: JobRow,
    unit_of_work: UnitOfWork,
    *,
    slice_keys: int = SLICE_KEYS,
    key_batch: int = KEY_BATCH,
    max_diffs: int | None = None,
) -> RunResult:
    """Execute (or resume) a parity job in SQL and store the summary and the diffs.

    A deliberate refusal (missing key map, no projection, purged or unfinished shadow, a map that is
    not one-to-one, more diffs than ``max_diffs`` = ``CEM_INGEST_PARITY_MAX_DIFFS``) is a
    configuration problem, not a flaky source, so it is not retried: the run and the job are closed
    as failed with a value-free reason. Any other error (connection lost, deadlock, timeout) closes
    nothing and returns ``retryable=True``: the worker backs off and requeues the job, which resumes
    from the committed slices / loaded pairs. A crash (process death) leaves the job's lease to
    expire; the reclaimed job resumes the same way. The scratch pairs of a run that ended here are
    deleted right after it, in key batches.
    """
    actor = f"parity:{job.job_id}"
    blog = log.bind(job_id=job.job_id, kind="parity", attempt=job.attempts + 1)
    owner = job.lease_owner or ""
    cap = max_diffs if max_diffs is not None else get_settings().ingest_parity_max_diffs
    started = time.monotonic()
    blog.info("parity_started")
    try:
        outcome, counts, run = await _execute(
            job, unit_of_work, actor, owner, slice_keys, key_batch, cap
        )
    except Exception as exc:
        error = describe_failure(exc)
        deliberate = isinstance(exc, _DELIBERATE)
        code = "parity_failure" if isinstance(exc, ParityFailure) else None
        blog.error(
            "parity_failed",
            duration_ms=round((time.monotonic() - started) * 1000),
            retryable=not deliberate,
            exc_info=exc,
            **error_fields(exc, error_code=code),
        )
        if not deliberate:  # transient: close nothing; the worker retries and the run resumes
            return RunResult(None, "failed", 0, 0, 0, None, error, retryable=True)
        async with unit_of_work(actor) as store:
            ps = ParityStore(store.conn)
            failed_run = await ps.get_run(job.job_id)
            verdict, _ = await ps.job_gate(job.job_id, owner)
            if verdict == "lost":
                return _stopped("lost")  # no longer ours: write nothing
            if failed_run is not None:
                kept = (
                    await ps.totals(failed_run.parity_id)
                    if isinstance(exc, ParityDiffCapError)
                    else None
                )
                await ps.finish_run(
                    failed_run.parity_id, status="failed", counts=kept, error=error, strict=False
                )
            # JobStore.fail, not end_job: the run failed, so it costs an attempt (like every failed
            # run), and a pending pause / cancel request is logged as 'dropped'.
            ended = await JobStore(store.conn).fail(job.job_id, owner, error)
        if not ended:
            return replace(_stopped("lost"), write_lost=True)  # the lease was reclaimed first
        if failed_run is not None and failed_run.key_map:
            await purge_run_pairs(unit_of_work, actor, failed_run.parity_id)
        return RunResult(None, "failed", 0, 0, 0, None, error, retryable=False)
    if outcome != "lost" and run.key_map:
        await purge_run_pairs(unit_of_work, actor, run.parity_id)
    if counts is None:
        blog.info(
            "parity_stopped",
            outcome=outcome,
            duration_ms=round((time.monotonic() - started) * 1000),
        )
        return _stopped(outcome)
    blog.info(
        "parity_finished", matched=counts.matched, missing_left=counts.missing_left,
        missing_right=counts.missing_right, differing=counts.differing,
        rows_received=counts.left_total + counts.right_total, rows_changed=counts.differing,
        rows_rejected=0, duration_ms=round((time.monotonic() - started) * 1000),
    )  # fmt: skip
    return RunResult(
        None,
        "succeeded",
        counts.left_total + counts.right_total,
        counts.differing,
        0,
        None,
        None,
        False,
    )
