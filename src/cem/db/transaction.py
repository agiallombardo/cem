"""The one way to open a transaction against the hub.

Behind a transaction-mode pooler a session-level ``SET`` does not stick, and every table has a
trigger refusing writes from a non-UTC / non-ISO session. So the FIRST statement of EVERY
transaction is the ``set_config(..., true)`` line below (``true`` = local to this transaction).
``cem.actor`` is the audit actor read by ``core.audit_row()`` / the cost triggers.

``statement_timeout_ms`` (opt-in, API reads only) adds ``set_config('statement_timeout', ..., true)``
to that same statement: transaction-local, so it is gone at commit/rollback and never leaks to the
next user of the pooled connection. ``None`` or ``0`` leaves the server's setting untouched; a
non-zero value REPLACES any stricter role- or database-level ``statement_timeout`` (a DBA's 5 s
becomes the API's 15 s).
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
SESSION_SETTINGS_TIMEOUT_SQL = text(
    "SELECT set_config('TimeZone', 'UTC', true), "
    "set_config('DateStyle', 'ISO, MDY', true), "
    "set_config('cem.actor', :actor, true), "
    "set_config('statement_timeout', :timeout_ms, true)"
)


async def apply_session_settings(
    conn: AsyncConnection, actor: str, statement_timeout_ms: int | None = None
) -> None:
    if not actor or not actor.strip():
        raise ValueError("an audit actor is required for every transaction")
    if statement_timeout_ms:
        await conn.execute(
            SESSION_SETTINGS_TIMEOUT_SQL,
            {"actor": actor, "timeout_ms": str(statement_timeout_ms)},
        )
    else:
        await conn.execute(SESSION_SETTINGS_SQL, {"actor": actor})


@asynccontextmanager
async def transaction(
    engine: AsyncEngine, actor: str, *, statement_timeout_ms: int | None = None
) -> AsyncIterator[AsyncConnection]:
    """Open a transaction, apply UTC / ISO / actor (and an optional statement timeout), yield the
    connection, commit on success."""
    async with engine.begin() as conn:
        await apply_session_settings(conn, actor, statement_timeout_ms)
        yield conn
