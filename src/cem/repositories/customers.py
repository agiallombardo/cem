from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from cem.schemas.customers import CustomerLookupRow

LOOKUP_SQL = text(
    "SELECT customer_id, customer_name, lifecycle_status, source_system, entity_kind, "
    "source_key, source_name, source_status, norm_status, is_live, link_is_current, "
    "source_url, matched_input "
    "FROM core.lookup_by_any_id(:key)"
)


async def lookup_by_any_id(conn: AsyncConnection, key: str) -> list[CustomerLookupRow]:
    result = await conn.execute(LOOKUP_SQL, {"key": key})
    return [CustomerLookupRow.model_validate(dict(row)) for row in result.mappings().all()]
