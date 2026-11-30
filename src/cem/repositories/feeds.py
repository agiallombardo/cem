from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from cem.schemas.feeds import FeedHealthRow, FeedState, LateFeedRow

FEED_HEALTH_SQL = text("SELECT * FROM landing.v_feed_health ORDER BY source_system, entity")
# v_late_feed carries its own worst-first ORDER BY; keep it.
LATE_FEED_SQL = text("SELECT * FROM landing.v_late_feed")
_FEED_STATE = text(
    "SELECT ss.code AS source_system, f.entity, f.is_enabled, f.paused_until, h.health "
    "FROM landing.feed f "
    "JOIN core.source_system ss ON ss.source_system_id = f.source_system_id "
    "JOIN landing.v_feed_health h ON h.feed_id = f.feed_id "
    "WHERE ss.code = :code AND f.entity = :entity"
)


async def get_feed_state(
    conn: AsyncConnection, source_system: str, entity: str
) -> FeedState | None:
    row = (
        (await conn.execute(_FEED_STATE, {"code": source_system, "entity": entity}))
        .mappings()
        .first()
    )
    return FeedState.model_validate(dict(row)) if row else None


async def list_feed_health(conn: AsyncConnection) -> list[FeedHealthRow]:
    result = await conn.execute(FEED_HEALTH_SQL)
    return [FeedHealthRow.model_validate(dict(row)) for row in result.mappings().all()]


async def list_late_feeds(conn: AsyncConnection) -> list[LateFeedRow]:
    result = await conn.execute(LATE_FEED_SQL)
    return [LateFeedRow.model_validate(dict(row)) for row in result.mappings().all()]
