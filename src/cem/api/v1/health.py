from __future__ import annotations

import structlog
from fastapi import APIRouter, Request
from sqlalchemy import text

from cem.api.deps import EngineDep
from cem.api.errors import ApiError
from cem.logging import error_fields
from cem.schemas.common import HealthStatus, errors

router = APIRouter()
log = structlog.get_logger(__name__)


@router.get("/live", summary="Process is up (no database)", responses=errors(500))
async def live() -> HealthStatus:
    return HealthStatus()


@router.get(
    "/ready",
    summary="Database answers SELECT 1",
    responses=errors(500, 503, s503="The database is not reachable (not_ready)"),
)
async def ready(engine: EngineDep, request: Request) -> HealthStatus:
    # Probes arrive every few seconds: log only the healthy <-> unhealthy transitions.
    state = request.app.state
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception as exc:
        if getattr(state, "ready_ok", True):
            state.ready_ok = False
            log.warning("readiness_changed", ready=False, exc_info=exc, **error_fields(exc))
        raise ApiError(503, "not_ready", "The database is not reachable") from exc
    if not getattr(state, "ready_ok", True):
        state.ready_ok = True
        log.info("readiness_changed", ready=True)
    return HealthStatus()
