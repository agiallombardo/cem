from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Path

from cem.api.auth import WriteCaller, read_caller
from cem.api.deps import EngineDep, ReadConn
from cem.db.transaction import transaction
from cem.ingestion import service
from cem.ingestion.errors import FeedNotRegisteredError
from cem.repositories import feeds as repo
from cem.schemas.common import AUTHED, errors
from cem.schemas.feeds import FeedHealthRow, FeedState, LateFeedRow
from cem.schemas.ingest import FeedPause
from cem.schemas.types import CONTROL_CHARS_RULE, MAX_NAME_LENGTH, SafeText

router = APIRouter()
reads = [Depends(read_caller)]

SourceSystemPath = Annotated[
    SafeText,
    Path(
        min_length=1,
        max_length=MAX_NAME_LENGTH,
        description=f"Source system code. {CONTROL_CHARS_RULE}",
    ),
]
EntityPath = Annotated[
    SafeText,
    Path(min_length=1, max_length=MAX_NAME_LENGTH, description=f"Entity. {CONTROL_CHARS_RULE}"),
]

_FEED_WRITE_ERRORS = errors(
    *AUTHED, 403, 404, 422, s404="No feed is registered for this source system and entity"
)


@router.get(
    "/health",
    dependencies=reads,
    summary="Health of every registered feed",
    responses=errors(*AUTHED),
)
async def feed_health(conn: ReadConn) -> list[FeedHealthRow]:
    return await repo.list_feed_health(conn)


@router.get(
    "/late",
    dependencies=reads,
    summary="Feeds that need attention now, worst first",
    responses=errors(*AUTHED),
)
async def late_feeds(conn: ReadConn) -> list[LateFeedRow]:
    return await repo.list_late_feeds(conn)


async def _state(engine: EngineDep, actor: str, source_system: str, entity: str) -> FeedState:
    async with transaction(engine, actor) as conn:
        state = await repo.get_feed_state(conn, source_system, entity)
    if state is None:
        raise FeedNotRegisteredError(f"no landing.feed row for {source_system}/{entity}")
    return state


@router.post(
    "/{source_system}/{entity}/pause",
    summary="Pause a feed (needs the operate scope and X-CEM-Actor)",
    responses=_FEED_WRITE_ERRORS,
)
async def pause_feed(
    source_system: SourceSystemPath,
    entity: EntityPath,
    caller: WriteCaller,
    engine: EngineDep,
    body: FeedPause | None = None,
) -> FeedState:
    """Without ``until`` the feed is switched off (``is_enabled = false``) until resumed; with it,
    ``paused_until`` is set. The scheduler skips the feed; running jobs finish. Returns the feed's
    state after the change."""
    await service.pause_feed(
        engine, caller.actor, source_system, entity, body.until if body else None
    )
    return await _state(engine, caller.actor, source_system, entity)


@router.post(
    "/{source_system}/{entity}/resume",
    summary="Resume a feed (needs the operate scope and X-CEM-Actor)",
    responses=_FEED_WRITE_ERRORS,
)
async def resume_feed(
    source_system: SourceSystemPath, entity: EntityPath, caller: WriteCaller, engine: EngineDep
) -> FeedState:
    """Re-enables the feed and clears ``paused_until``. Returns the feed's state afterwards."""
    await service.resume_feed(engine, caller.actor, source_system, entity)
    return await _state(engine, caller.actor, source_system, entity)
