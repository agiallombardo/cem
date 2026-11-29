"""Shared FastAPI dependencies."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from cem.api.auth import Caller, read_caller, write_caller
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
) -> AsyncIterator[AsyncConnection]:
    """A transaction with UTC/ISO and the audit actor applied. Reads: actor defaults to the app."""
    async with transaction(engine, caller.actor) as conn:
        yield conn


async def write_conn(
    caller: Annotated[Caller, Depends(write_caller)],
    engine: Annotated[AsyncEngine, Depends(get_engine)],
) -> AsyncIterator[AsyncConnection]:
    """Same, for write requests: X-CEM-Actor is mandatory (enforced by ``write_caller``)."""
    async with transaction(engine, caller.actor) as conn:
        yield conn


ReadConn = Annotated[AsyncConnection, Depends(read_conn)]
WriteConn = Annotated[AsyncConnection, Depends(write_conn)]
EngineDep = Annotated[AsyncEngine, Depends(get_engine)]
