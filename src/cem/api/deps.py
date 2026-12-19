"""Shared FastAPI dependencies."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from cem.api.auth import Caller, read_caller
from cem.config import Settings
from cem.db.transaction import transaction


def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_engine(request: Request) -> AsyncEngine:
    engine: AsyncEngine = request.app.state.engine
    return engine


async def read_conn(
    caller: Annotated[Caller, Depends(read_caller)],
    engine: Annotated[AsyncEngine, Depends(get_engine)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> AsyncIterator[AsyncConnection]:
    """A transaction with UTC/ISO and the audit actor applied, and a ``statement_timeout`` of
    ``CEM_API_STATEMENT_TIMEOUT_MS`` for this transaction only (``set_config(..., true)`` is
    transaction-local, so it holds behind a transaction-mode pooler). Reads: actor defaults to the app."""
    async with transaction(engine, caller.actor) as conn:
        await conn.execute(
            text("SELECT set_config('statement_timeout', :ms, true)"),
            {"ms": str(settings.api_statement_timeout_ms)},
        )
        yield conn


# scope="function": the transaction commits and the pooled connection is released when the route
# function returns, BEFORE the response body is sent. A request-scoped dependency would hold the
# connection (and a pooler backend) open while a slow client reads a large page.
ReadConn = Annotated[AsyncConnection, Depends(read_conn, scope="function")]
EngineDep = Annotated[AsyncEngine, Depends(get_engine)]
