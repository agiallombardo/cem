from __future__ import annotations

from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from cem.schemas.ingest import (
    IngestStatus,
    JobControlOut,
    JobOut,
    JobPage,
    ParityDiffOut,
    ParityRunOut,
)
from cem.schemas.pagination import (
    decode_control_cursor,
    decode_diff_cursor,
    decode_job_cursor,
    encode_control_cursor,
    encode_diff_cursor,
    encode_job_cursor,
)

# parity_run.job_id is UNIQUE, so the LEFT JOIN never multiplies rows.
_JOB_SELECT = (
    "SELECT j.job_id, j.kind, ss.code AS source_system, j.entity, j.status, j.control_request, "
    "j.priority, j.requested_by, j.start_watermark, j.window_from, j.window_to, j.not_before, "
    "j.attempts, j.max_attempts, j.last_error, j.created_at, j.started_at, j.finished_at, "
    "j.shadow_purged_at, c.pages_done, c.rows_done, c.watermark AS progress_watermark, "
    "pr.parity_id, fc.phase AS fc_phase, fc.seen_count AS fc_seen_count, "
    "fc.live_count AS fc_live_count, fc.candidate_count AS fc_candidate_count, "
    "fc.deleted_count AS fc_deleted_count, fc.restarts AS fc_restarts "
    "FROM landing.ingest_job j JOIN core.source_system ss ON ss.source_system_id = j.source_system_id "
    "LEFT JOIN landing.ingest_checkpoint c ON c.job_id = j.job_id "
    "LEFT JOIN landing.parity_run pr ON pr.job_id = j.job_id "
    "LEFT JOIN landing.full_compare_state fc ON fc.job_id = j.job_id "
)
_GET_JOB = text(_JOB_SELECT + "WHERE j.job_id = :job_id")
_STATUS = text(
    "SELECT queued, queued_due, running, paused, expired_leases, oldest_due_age "
    "FROM landing.v_ingest_status"
)
_PARITY_SELECT = (
    "SELECT p.parity_id, p.job_id, p.status, p.compare_mode, p.key_map, "
    "ls.code AS left_source_system, p.left_entity, p.left_shadow_job_id, "
    "rs.code AS right_source_system, p.right_entity, p.right_shadow_job_id, "
    "p.matched, p.missing_left, p.missing_right, p.differing, p.truncated, p.error, p.started_at, "
    "p.finished_at "
    "FROM landing.parity_run p "
    "JOIN core.source_system ls ON ls.source_system_id = p.left_source_system_id "
    "JOIN core.source_system rs ON rs.source_system_id = p.right_source_system_id "
)
_JOB_CONTROLS = (
    "SELECT control_id, action, outcome, actor, error_code, request_id, changed_fields, at "
    "FROM landing.ingest_job_control WHERE job_id = :job_id "
)
_GET_PARITY = text(_PARITY_SELECT + "WHERE p.parity_id = :parity_id")
_GET_PARITY_BY_JOB = text(_PARITY_SELECT + "WHERE p.job_id = :job_id")


def _job_out(row: Any, include_actor: bool = True) -> JobOut:
    data = dict(row)
    if not include_actor:
        data["requested_by"] = None
    parts = {k.removeprefix("fc_"): data.pop(k) for k in [k for k in data if k.startswith("fc_")]}
    data["full_compare"] = parts if parts.get("phase") is not None else None
    return JobOut.model_validate(data)


async def get_job(
    conn: AsyncConnection, job_id: int, *, include_actor: bool = True
) -> JobOut | None:
    """``include_actor=False`` (read-scope callers) blanks ``requested_by``."""
    row = (await conn.execute(_GET_JOB, {"job_id": job_id})).mappings().first()
    return _job_out(row, include_actor) if row else None


async def list_job_controls(
    conn: AsyncConnection, job_id: int, *, limit: int = 100, cursor: str | None = None
) -> tuple[list[JobControlOut], str | None]:
    """A job's pause / resume / cancel / merge history, oldest first, keyset-paged on ``control_id``
    (``ingest_job_control_job_idx`` serves the filter). ``control_id`` is the insert order: a row
    whose transaction commits after a later one can be missed by a reader that already paged past
    it (a read from the start shows it). Returns the page and the next cursor (None on the last
    page). A bad ``cursor`` raises ``InvalidCursorError``."""
    params: dict[str, Any] = {"job_id": job_id, "limit": limit + 1}
    sql = _JOB_CONTROLS
    if cursor is not None:
        params["after_id"] = decode_control_cursor(cursor)
        sql += "AND control_id > :after_id "
    sql += "ORDER BY control_id LIMIT :limit"
    rows = (await conn.execute(text(sql), params)).mappings().all()
    items = [JobControlOut.model_validate(dict(r)) for r in rows]
    more = len(items) > limit
    items = items[:limit]
    return items, encode_control_cursor(items[-1].control_id) if more else None


def list_jobs_query(
    *,
    status: str | None = None,
    kind: str | None = None,
    source_system: str | None = None,
    entity: str | None = None,
    limit: int = 50,
    after: tuple[Any, int] | None = None,
) -> tuple[str, dict[str, Any]]:
    """The ``list_jobs`` statement and its parameters (separate so a test can EXPLAIN it).

    The source system filter is on ``j.source_system_id`` compared with a scalar subquery on the
    code, not on ``ss.code`` through the join: the subquery is an InitPlan whose value becomes an
    index condition, so ``ingest_job_source_idx`` / ``ingest_job_feed_idx`` serve the ordered keyset
    page. Filtering ``ss.code`` would take the id from the join and lose the index order."""
    where: list[str] = []
    params: dict[str, Any] = {"limit": limit + 1}
    for column, name, value in (
        ("j.status", "status", status),
        ("j.kind", "kind", kind),
        ("j.entity", "entity", entity),
    ):
        if value is not None:
            where.append(f"{column} = :{name}")
            params[name] = value
    if source_system is not None:
        where.append(
            "j.source_system_id = "
            "(SELECT s.source_system_id FROM core.source_system s WHERE s.code = :source_system)"
        )
        params["source_system"] = source_system
    if after is not None:
        params["after_at"], params["after_id"] = after
        where.append("(j.created_at, j.job_id) < (:after_at, :after_id)")
    sql = _JOB_SELECT + (f"WHERE {' AND '.join(where)} " if where else "")
    sql += "ORDER BY j.created_at DESC, j.job_id DESC LIMIT :limit"
    return sql, params


async def list_jobs(
    conn: AsyncConnection,
    *,
    status: str | None = None,
    kind: str | None = None,
    source_system: str | None = None,
    entity: str | None = None,
    limit: int = 50,
    cursor: str | None = None,
    include_actor: bool = True,
) -> JobPage:
    """Newest first, keyset-paged on ``(created_at DESC, job_id DESC)``.

    The ORDER BY matches ``ingest_job_status_idx`` (status filter), ``ingest_job_feed_idx``
    (source system + entity), ``ingest_job_kind_idx`` (kind), ``ingest_job_source_idx`` (source
    system alone) and ``ingest_job_created_idx`` (no filter). Filters are added only when set, so the planner sees plain equality
    predicates (see :func:`list_jobs_query` for the source system). A bad ``cursor`` raises
    ``InvalidCursorError``.
    """
    after = decode_job_cursor(cursor) if cursor is not None else None
    sql, params = list_jobs_query(
        status=status,
        kind=kind,
        source_system=source_system,
        entity=entity,
        limit=limit,
        after=after,
    )
    rows = (await conn.execute(text(sql), params)).mappings().all()
    jobs = [_job_out(r, include_actor) for r in rows]
    more = len(jobs) > limit
    jobs = jobs[:limit]
    next_cursor = encode_job_cursor(jobs[-1].created_at, jobs[-1].job_id) if more else None
    return JobPage(items=jobs, next_cursor=next_cursor)


async def ingest_status(conn: AsyncConnection) -> IngestStatus:
    row = (await conn.execute(_STATUS)).mappings().one()
    return IngestStatus.model_validate(dict(row))


async def get_parity(conn: AsyncConnection, parity_id: int) -> ParityRunOut | None:
    row = (await conn.execute(_GET_PARITY, {"parity_id": parity_id})).mappings().first()
    return ParityRunOut.model_validate(dict(row)) if row else None


async def get_parity_by_job(conn: AsyncConnection, job_id: int) -> ParityRunOut | None:
    row = (await conn.execute(_GET_PARITY_BY_JOB, {"job_id": job_id})).mappings().first()
    return ParityRunOut.model_validate(dict(row)) if row else None


async def list_diffs(
    conn: AsyncConnection,
    parity_id: int,
    kind: str | None,
    limit: int,
    cursor: str | None = None,
) -> tuple[list[ParityDiffOut], str | None]:
    """Keyset-paged on ``(diff_kind, parity_diff_id)``: the order of ``parity_diff_page_idx``.

    Returns the page and the next cursor (None on the last page). A bad ``cursor`` raises
    ``InvalidCursorError``.
    """
    where = ["parity_id = :parity_id"]
    params: dict[str, Any] = {"parity_id": parity_id, "limit": limit + 1}
    if kind is not None:
        where.append("diff_kind = :kind")
        params["kind"] = kind
    if cursor is not None:
        params["after_kind"], params["after_id"] = decode_diff_cursor(cursor)
        where.append("(diff_kind, parity_diff_id) > (:after_kind, :after_id)")
    sql = (
        "SELECT parity_diff_id, diff_kind, left_key, right_key, left_hash, right_hash "  # noqa: S608
        f"FROM landing.parity_diff WHERE {' AND '.join(where)} "
        "ORDER BY diff_kind, parity_diff_id LIMIT :limit"
    )
    rows = (await conn.execute(text(sql), params)).mappings().all()
    out: list[ParityDiffOut] = []
    for r in rows:
        d = dict(r)
        for col in ("left_hash", "right_hash"):
            d[col] = bytes(d[col]).hex() if d[col] is not None else None
        out.append(ParityDiffOut.model_validate(d))
    more = len(out) > limit
    out = out[:limit]
    next_cursor = encode_diff_cursor(out[-1].diff_kind, out[-1].parity_diff_id) if more else None
    return out, next_cursor
