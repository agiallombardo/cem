from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, Request, Response
from pydantic import AfterValidator, StringConstraints

from cem.api.auth import OperateReadCaller, ReadCaller, WriteCaller, read_caller
from cem.api.deps import EngineDep, ReadConn
from cem.api.errors import ApiError
from cem.api.middleware import request_log
from cem.db.transaction import transaction
from cem.ingestion import service
from cem.ingestion.errors import JobNotFoundError
from cem.repositories import ingest as repo
from cem.schemas.common import AUTHED, errors
from cem.schemas.ingest import (
    IngestStatus,
    JobControlList,
    JobCreate,
    JobOut,
    JobPage,
    JobStarted,
    ParityDiffPage,
    ParityRunOut,
)
from cem.schemas.pagination import MAX_CURSOR_LENGTH, InvalidCursorError
from cem.schemas.types import (
    CONTROL_CHARS_RULE,
    DiffKind,
    JobKind,
    JobStatus,
    SafeName,
    no_control_chars,
)

router = APIRouter()
reads = [Depends(read_caller)]

CursorQuery = Annotated[
    Annotated[
        str, StringConstraints(max_length=MAX_CURSOR_LENGTH), AfterValidator(no_control_chars)
    ]
    | None,
    Query(
        min_length=1,
        description="Opaque `next_cursor` of the previous page. Empty, over "
        f"{MAX_CURSOR_LENGTH} characters, or with a control character: 422 validation_error; any "
        "other bad value: 422 invalid_cursor.",
    ),
]

_JOB_404 = "No job with this id (job_not_found)"
_PARITY_404 = "No parity run with this id (parity_not_found)"


def _bad_cursor() -> ApiError:
    return ApiError(
        422,
        "invalid_cursor",
        "cursor is not valid; use a next_cursor from this list",
        fields=["query.cursor"],
    )


async def _job(engine: EngineDep, actor: str, job_id: int) -> JobOut:
    async with transaction(engine, actor) as conn:
        job = await repo.get_job(conn, job_id)
    if job is None:
        raise JobNotFoundError(f"job {job_id} not found")
    return job


@router.post(
    "/jobs",
    status_code=201,
    summary="Start a manual, backfill, shadow or parity job",
    responses={
        200: {
            "model": JobStarted,
            "description": "An equivalent job is already active in the feed's lane: the request "
            "was coalesced into it (`coalesced: true`); nothing new was created.",
        },
        201: {
            "model": JobStarted,
            "description": "A new job was queued.",
            "headers": {
                "Location": {
                    "description": "Path of the new job (GET /ingest/jobs/{job_id}).",
                    "schema": {"type": "string"},
                }
            },
        },
        **errors(
            *AUTHED,
            403,
            404,
            409,
            422,
            s404="No feed is registered for the source system and entity, or a parity side is not a "
            "registered feed (feed_not_registered)",
            s409="conflicting_active_job (a different request is already active in this lane; "
            "the body carries `active_job_id`), invalid_job_state, feed_disabled, shadow_purged "
            "or shadow_not_ready",
        ),
    },
)
async def start_job(
    body: JobCreate,
    caller: WriteCaller,
    engine: EngineDep,
    request: Request,
    response: Response,
) -> JobStarted:
    """Needs the operate scope and X-CEM-Actor.

    If the feed already has an active job in the same lane and the request is *equivalent* to it,
    the request is merged into it (``coalesced = true``, HTTP 200) instead of creating a second
    one. A different request (another backfill window, other parity sides or mode, another start
    watermark) is refused with 409 ``conflicting_active_job``.
    """
    parity = None
    if body.parity is not None:
        p = body.parity
        parity = service.ParitySpec(
            service.SideSpec(**p.left.model_dump()),
            service.SideSpec(**p.right.model_dump()),
            p.compare_mode,
            p.key_map,
        )
    result = await service.start_job(
        engine,
        caller.actor,
        kind=body.kind,
        source_system=body.source_system,
        entity=body.entity,
        start_watermark=body.start_watermark,
        window_from=body.window_from,
        window_to=body.window_to,
        priority=body.priority,
        parity=parity,
        wide_event=request_log(request),
    )
    request_log(request).update(
        job_id=result.job_id, job_created=result.created, job_coalesced=result.coalesced
    )
    if result.created:
        response.headers["Location"] = request.app.url_path_for("get_job", job_id=result.job_id)
    else:
        response.status_code = 200
    return JobStarted(
        job=await _job(engine, caller.actor, result.job_id),
        created=result.created,
        coalesced=result.coalesced,
        merged_fields=list(result.merged_fields) or None,
    )


@router.get(
    "/jobs",
    summary="List jobs, newest first",
    responses=errors(*AUTHED, 422),
)
async def list_jobs(
    conn: ReadConn,
    caller: ReadCaller,
    status: JobStatus | None = None,
    kind: JobKind | None = None,
    source_system: Annotated[
        SafeName | None,
        Query(min_length=1, description=f"Source system code. {CONTROL_CHARS_RULE}"),
    ] = None,
    entity: Annotated[
        SafeName | None, Query(min_length=1, description=f"Entity. {CONTROL_CHARS_RULE}")
    ] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    cursor: CursorQuery = None,
) -> JobPage:
    """Keyset-paged on ``(created_at DESC, job_id DESC)``: pass ``next_cursor`` back as ``cursor``
    until it is null. The list is stable while jobs are added (new jobs appear before the first
    page, never inside a later one). ``requested_by`` is null unless the key has the operate
    scope."""
    try:
        return await repo.list_jobs(
            conn, status=status, kind=kind, source_system=source_system, entity=entity,
            limit=limit, cursor=cursor,
            include_actor=caller.scope == "operate",
        )  # fmt: skip
    except InvalidCursorError:
        raise _bad_cursor() from None


@router.get(
    "/jobs/{job_id}",
    summary="One job with its checkpoint progress",
    responses=errors(*AUTHED, 404, 422, s404=_JOB_404),
)
async def get_job(job_id: int, conn: ReadConn, caller: ReadCaller) -> JobOut:
    """``requested_by`` is null unless the key has the operate scope."""
    job = await repo.get_job(conn, job_id, include_actor=caller.scope == "operate")
    if job is None:
        raise JobNotFoundError(f"job {job_id} not found")
    return job


@router.get(
    "/jobs/{job_id}/parity",
    dependencies=reads,
    summary="The parity run of a parity job",
    responses=errors(
        *AUTHED,
        404,
        422,
        s404="No job with this id (job_not_found), or the job has no parity run (parity_not_found)",
    ),
)
async def get_job_parity(job_id: int, conn: ReadConn) -> ParityRunOut:
    run = await repo.get_parity_by_job(conn, job_id)
    if run is not None:
        return run
    if await repo.get_job(conn, job_id) is None:
        raise JobNotFoundError(f"job {job_id} not found")
    raise ApiError(404, "parity_not_found", f"job {job_id} has no parity run")


@router.get(
    "/jobs/{job_id}/controls",
    summary="A job's pause / resume / cancel / merge history (operate scope)",
    responses=errors(*AUTHED, 403, 404, 422, s404=_JOB_404),
)
async def get_job_controls(
    job_id: int,
    caller: OperateReadCaller,
    engine: EngineDep,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    cursor: CursorQuery = None,
) -> JobControlList:
    """Needs the **operate** scope (the history names the people who acted); a read key gets 403.

    Every control call on the job, oldest first: who asked, what came of it (applied, requested,
    honoured by a worker, noop, refused with its error code, dropped when a request never took
    effect) and the API request id. A start request that coalesced into this queued job and
    changed it shows as action ``merge`` (actor = the merging requester, ``changed_fields`` = the
    names of the fields it changed, never values). Kept forever. Keyset-paged on ``control_id``: pass
    ``next_cursor`` back as ``cursor`` until it is null."""
    async with transaction(engine, caller.actor) as conn:
        if await repo.get_job(conn, job_id) is None:
            raise JobNotFoundError(f"job {job_id} not found")
        try:
            items, next_cursor = await repo.list_job_controls(
                conn, job_id, limit=limit, cursor=cursor
            )
        except InvalidCursorError:
            raise _bad_cursor() from None
    return JobControlList(job_id=job_id, items=items, next_cursor=next_cursor)


_CONTROL_ERRORS = errors(
    *AUTHED,
    403,
    404,
    409,
    422,
    s404=_JOB_404,
    s409="The job's state does not allow this (invalid_job_state), or a worker holds the job's "
    "row right now (job_busy: the call was retried for about 6 seconds; try again after the "
    "Retry-After header)",
)
# Only job_busy sets Retry-After; declared on the 409 so a client library knows to read it.
_CONTROL_ERRORS[409]["headers"] = {
    "Retry-After": {
        "description": "Seconds to wait before trying again (job_busy only).",
        "schema": {"type": "integer", "minimum": 0},
    }
}


@router.post(
    "/jobs/{job_id}/pause",
    summary="Pause a job (a running job pauses between pages)",
    responses=_CONTROL_ERRORS,
)
async def pause_job(
    job_id: int, caller: WriteCaller, engine: EngineDep, request: Request
) -> JobOut:
    """Refused (409) for parity jobs and for finished jobs; pausing a paused job (or one with a
    pause already pending) is a 200 no-op. A running job pauses at its next page boundary, so its
    status stays ``running`` (with ``control_request: pause``) until then."""
    await service.control_job(
        engine, caller.actor, job_id, "pause", wide_event=request_log(request)
    )
    return await _job(engine, caller.actor, job_id)


@router.post(
    "/jobs/{job_id}/resume",
    summary="Resume a paused job from its checkpoint",
    responses=_CONTROL_ERRORS,
)
async def resume_job(
    job_id: int, caller: WriteCaller, engine: EngineDep, request: Request
) -> JobOut:
    await service.control_job(
        engine, caller.actor, job_id, "resume", wide_event=request_log(request)
    )
    return await _job(engine, caller.actor, job_id)


@router.post(
    "/jobs/{job_id}/cancel",
    summary="Cancel a job (a running job stops between pages)",
    responses=_CONTROL_ERRORS,
)
async def cancel_job(
    job_id: int, caller: WriteCaller, engine: EngineDep, request: Request
) -> JobOut:
    """A queued or paused job is cancelled at once; a running one at its next page boundary."""
    await service.control_job(
        engine, caller.actor, job_id, "cancel", wide_event=request_log(request)
    )
    return await _job(engine, caller.actor, job_id)


@router.get("/status", dependencies=reads, summary="Queue summary", responses=errors(*AUTHED))
async def status(conn: ReadConn) -> IngestStatus:
    return await repo.ingest_status(conn)


@router.get(
    "/parity/{parity_id}",
    dependencies=reads,
    summary="A parity run's summary",
    responses=errors(*AUTHED, 404, 422, s404=_PARITY_404),
)
async def get_parity(parity_id: int, conn: ReadConn) -> ParityRunOut:
    run = await repo.get_parity(conn, parity_id)
    if run is None:
        raise ApiError(404, "parity_not_found", f"parity run {parity_id} not found")
    return run


@router.get(
    "/parity/{parity_id}/diffs",
    dependencies=reads,
    summary="A parity run's differences, paged",
    responses=errors(*AUTHED, 404, 422, s404=_PARITY_404),
)
async def parity_diffs(
    parity_id: Annotated[int, Path()],
    conn: ReadConn,
    kind: DiffKind | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    cursor: CursorQuery = None,
) -> ParityDiffPage:
    """Keyset-paged on ``(diff_kind, parity_diff_id)``: pass ``next_cursor`` back as ``cursor``."""
    run = await repo.get_parity(conn, parity_id)
    if run is None:
        raise ApiError(404, "parity_not_found", f"parity run {parity_id} not found")
    try:
        rows, next_cursor = await repo.list_diffs(conn, parity_id, kind, limit, cursor)
    except InvalidCursorError:
        raise _bad_cursor() from None
    return ParityDiffPage(
        compare_mode=run.compare_mode, items=rows, limit=limit, next_cursor=next_cursor
    )
