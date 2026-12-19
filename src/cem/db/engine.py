"""Async SQLAlchemy engine for the hub database."""

from __future__ import annotations

from sqlalchemy import Engine
from sqlalchemy import create_engine as create_sync_engine
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from cem.config import Settings


def create_engine(settings: Settings, *, url: str | None = None) -> AsyncEngine:
    """Build the pooled async engine (the owner's: ``CEM_DATABASE_URL``; ``url`` overrides it).

    The target sits behind a TRANSACTION-mode pooler, so server-side prepared statements
    (``prepare_threshold=None``) and session-level ``SET`` cannot be relied on. Per-transaction
    settings are applied by :func:`cem.db.transaction.transaction`.
    """
    return create_async_engine(
        url if url is not None else settings.database_url.get_secret_value(),
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_recycle=settings.db_pool_recycle_s,
        pool_pre_ping=True,
        connect_args={"prepare_threshold": None},
    )


def api_url_is_set(settings: Settings) -> bool:
    """True when the API has its own database URL (``CEM_API_DATABASE_URL``)."""
    return settings.api_database_url is not None


def create_api_engine(settings: Settings) -> AsyncEngine:
    """The API's engine: ``CEM_API_DATABASE_URL`` (a role granted by ``cem db api-role grant``), or
    ``CEM_DATABASE_URL`` when that is unset (the owner: development only; startup warns).

    Only the API process uses it. The worker, the scheduler, the CLI and the migrations connect as
    the owner with :func:`create_engine`: they create partitions, run the shadow and parity work and
    need owner rights.
    """
    api_url = settings.api_database_url
    return create_engine(settings, url=api_url.get_secret_value() if api_url is not None else None)


#: Bounds of the startup role check: a connect that does not complete, and a statement that does not
#: return, are both given up after 5 s (the check is then skipped as a connectivity failure).
ROLE_CHECK_TIMEOUT_S = 5


def create_api_check_engine(settings: Settings) -> Engine:
    """A short-lived SYNC engine on the API's URL for the startup role check (one connection, no
    pool, bounded by ``ROLE_CHECK_TIMEOUT_S``). Sync because the app factory runs inside uvicorn's
    event loop, where ``asyncio.run`` is not available. The caller disposes it."""
    api_url = settings.api_database_url
    url = (api_url or settings.database_url).get_secret_value()
    return create_sync_engine(
        url,
        poolclass=NullPool,
        connect_args={
            "prepare_threshold": None,
            "connect_timeout": ROLE_CHECK_TIMEOUT_S,
            "options": f"-c statement_timeout={ROLE_CHECK_TIMEOUT_S * 1000}",
        },
    )
