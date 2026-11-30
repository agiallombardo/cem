"""Async SQLAlchemy engine for the hub database."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from cem.config import Settings


def create_engine(settings: Settings) -> AsyncEngine:
    """Build the pooled async engine.

    The target sits behind a TRANSACTION-mode pooler, so server-side prepared statements
    (``prepare_threshold=None``) and session-level ``SET`` cannot be relied on. Per-transaction
    settings are applied by :func:`cem.db.transaction.transaction`.
    """
    return create_async_engine(
        settings.database_url.get_secret_value(),
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_recycle=settings.db_pool_recycle_s,
        pool_pre_ping=True,
        connect_args={"prepare_threshold": None},
    )
