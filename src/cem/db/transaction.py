"""The one way to open a transaction against the hub.

Behind a transaction-mode pooler a session-level ``SET`` does not stick, and every table has a
trigger refusing writes from a non-UTC / non-ISO session. So the FIRST statement of EVERY
transaction is the ``set_config(..., true)`` line below (``true`` = local to this transaction).
``cem.actor`` is the audit actor read by ``core.audit_row()`` / the cost triggers.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

SESSION_SETTINGS_SQL = text(
    "SELECT set_config('TimeZone', 'UTC', true), "
    "set_config('DateStyle', 'ISO, MDY', true), "
    "set_config('cem.actor', :actor, true)"
)


async def apply_session_settings(conn: AsyncConnection, actor: str) -> None:
    if not actor or not actor.strip():
        raise ValueError("an audit actor is required for every transaction")
    await conn.execute(SESSION_SETTINGS_SQL, {"actor": actor})


@asynccontextmanager
async def transaction(engine: AsyncEngine, actor: str) -> AsyncIterator[AsyncConnection]:
    """Open a transaction, apply UTC / ISO / actor, yield the connection, commit on success."""
    async with engine.begin() as conn:
        await apply_session_settings(conn, actor)
        yield conn
