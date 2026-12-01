from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Path
from sqlalchemy.ext.asyncio import AsyncConnection

from cem.api.auth import WriteCaller, read_caller
from cem.api.deps import EngineDep, ReadConn
from cem.ingestion import service
from cem.ingestion.errors import FeedNotRegisteredError
from cem.ingestion.service import clip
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

_BARE_ARRAY = (
    "Live endpoint: consumers read a JSON array, so the wire stays; the list is bounded by the "
    "registered feeds (tens) and is not paged."
)
_LAST_WRITE_WINS = (
    "Last write wins: the call sets the feed's state, so repeating it leaves the same state."
)

_FEED_WRITE_ERRORS = errors(
    *AUTHED, 403, 404, 413, 422, s404="No feed is registered for this source system and entity"
)


@router.get(
    "/health",
    dependencies=reads,
    summary="Health of every registered feed",
    openapi_extra={"x-lint-ignore": {"bare-array": _BARE_ARRAY}},
    responses=errors(*AUTHED),
)
async def feed_health(conn: ReadConn) -> list[FeedHealthRow]:
    return await repo.list_feed_health(conn)


@router.get(
    "/late",
    dependencies=reads,
    summary="Feeds that need attention now, worst first",
    openapi_extra={"x-lint-ignore": {"bare-array": _BARE_ARRAY}},
    responses=errors(*AUTHED),
)
async def late_feeds(conn: ReadConn) -> list[LateFeedRow]:
    return await repo.list_late_feeds(conn)


def _state_reader(source_system: str, entity: str) -> service.FeedReader:
    """Reads the feed's state on the transaction that changed it (never a second one)."""

    async def read(conn: AsyncConnection) -> FeedState:
        state = await repo.get_feed_state(conn, source_system, entity)
        if state is None:
            raise FeedNotRegisteredError(
                f"no landing.feed row for {clip(source_system)}/{clip(entity)}"
            )
        return state

    return read


@router.post(
    "/{source_system}/{entity}/pause",
    summary="Pause a feed (needs the operate scope and X-CEM-Actor)",
    openapi_extra={"x-idempotent": _LAST_WRITE_WINS},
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
    state: FeedState = await service.pause_feed(
        engine,
        caller.actor,
        source_system,
        entity,
        body.until if body else None,
        _state_reader(source_system, entity),
    )
    return state


@router.post(
    "/{source_system}/{entity}/resume",
    summary="Resume a feed (needs the operate scope and X-CEM-Actor)",
    openapi_extra={"x-idempotent": _LAST_WRITE_WINS},
    responses=_FEED_WRITE_ERRORS,
)
async def resume_feed(
    source_system: SourceSystemPath, entity: EntityPath, caller: WriteCaller, engine: EngineDep
) -> FeedState:
    """Re-enables the feed and clears ``paused_until``. Returns the feed's state afterwards."""
    state: FeedState = await service.resume_feed(
        engine, caller.actor, source_system, entity, _state_reader(source_system, entity)
    )
    return state
