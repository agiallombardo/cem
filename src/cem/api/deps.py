"""Shared FastAPI dependencies."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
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
    """A transaction with UTC/ISO and the audit actor applied. Reads: actor defaults to the app.
    Bounded by ``CEM_API_READ_STATEMENT_TIMEOUT_MS`` (0 = unbounded); a cancelled statement is a
    503 ``database_unavailable`` (psycopg ``QueryCanceled`` is an OperationalError)."""
    timeout_ms = settings.api_read_statement_timeout_ms or None
    async with transaction(engine, caller.actor, statement_timeout_ms=timeout_ms) as conn:
        yield conn


# scope="function": the transaction commits and the pooled connection is released when the route
# function returns, BEFORE the response body is sent. A request-scoped dependency would hold the
# connection (and a pooler backend) open while a slow client reads a large page.
ReadConn = Annotated[AsyncConnection, Depends(read_conn, scope="function")]
EngineDep = Annotated[AsyncEngine, Depends(get_engine)]
