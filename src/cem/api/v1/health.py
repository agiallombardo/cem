from __future__ import annotations

import asyncio

import structlog
from fastapi import APIRouter, Request
from sqlalchemy import text

from cem.api.deps import EngineDep
from cem.api.errors import ApiError, retry_after_header
from cem.logging import error_fields
from cem.schemas.common import HealthStatus, errors

router = APIRouter()
#: The readiness check answers within this many seconds, connection wait and connect included, or
#: reports not_ready: a black-holed database host or an exhausted pool must not hang the probe.
READY_TIMEOUT_S = 5.0
_READY_SQL = text("SELECT 1")
log = structlog.get_logger(__name__)


@router.get(
    "/live",
    summary="Process is up (no database)",
    openapi_extra={"security": []},  # public: probes carry no key
    responses=errors(500),
)
async def live() -> HealthStatus:
    return HealthStatus()


@router.get(
    "/ready",
    summary="Database answers SELECT 1",
    openapi_extra={"security": []},  # public: probes carry no key
    responses=errors(500, 503, s503="The database is not reachable (not_ready)"),
)
async def ready(engine: EngineDep, request: Request) -> HealthStatus:
    # Probes arrive every few seconds: log only the healthy <-> unhealthy transitions.
    state = request.app.state
    try:
        async with asyncio.timeout(READY_TIMEOUT_S):
            async with engine.connect() as conn:
                try:
                    await conn.execute(_READY_SQL)
                except BaseException:
                    # Cancelled (or failed) mid-query: its state is unknown, so the connection is
                    # discarded, never returned to the pool to break the next request.
                    await asyncio.shield(conn.invalidate())
                    raise
    except Exception as exc:
        if getattr(state, "ready_ok", True):
            state.ready_ok = False
            log.warning("readiness_changed", ready=False, exc_info=exc, **error_fields(exc))
        raise ApiError(
            503, "not_ready", "The database is not reachable", retry_after_header()
        ) from exc
    if not getattr(state, "ready_ok", True):
        state.ready_ok = True
        log.info("readiness_changed", ready=True)
    return HealthStatus()
