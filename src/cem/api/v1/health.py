from __future__ import annotations

import asyncio

import structlog
from fastapi import APIRouter, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.api.deps import EngineDep
from cem.api.errors import ApiError, retry_after_header
from cem.logging import error_fields
from cem.schemas.common import HealthStatus, errors

router = APIRouter()
#: The readiness answer comes within this many seconds (connection wait and connect included), or
#: is not_ready: a black-holed database host or an exhausted pool must not hang the probe. The
#: check runs as a task of its own, so the answer does not wait for the driver's cancel and drain
#: of a dead connection (up to about 10 s, in the background); one check at a time per app.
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


async def _check(engine: AsyncEngine) -> None:
    async with engine.connect() as conn:
        try:
            await conn.execute(_READY_SQL)
        except BaseException:
            # Cancelled (or failed) mid-query: its state is unknown, so the connection is
            # discarded, never returned to the pool to break the next request.
            await asyncio.shield(conn.invalidate())
            raise


def _cut_off(task: asyncio.Task[None]) -> None:
    """The check's deadline: one cancel, never a second while the driver drains the first."""
    if not task.done() and not task.cancelling():
        task.cancel()


def _retrieved(task: asyncio.Task[None]) -> None:
    """Done callback: the check's exception is read, so asyncio never logs it as unretrieved."""
    if not task.cancelled():
        task.exception()


@router.get(
    "/ready",
    summary="Database answers SELECT 1",
    openapi_extra={"security": []},  # public: probes carry no key
    responses=errors(500, 503, s503="The database is not reachable (not_ready)"),
)
async def ready(engine: EngineDep, request: Request) -> HealthStatus:
    # Probes arrive every few seconds: log only the healthy <-> unhealthy transitions.
    state = request.app.state
    error: Exception | None = None
    task: asyncio.Task[None] | None = getattr(state, "ready_task", None)
    if task is not None and not task.done() and task.cancelling():
        # The last check was cut off and is still draining (a dead connection swallows the cancel
        # for up to about 10 s): answer at once and take no second connection.
        error = TimeoutError("the previous readiness check is still draining")
    else:
        if task is None or task.done():
            # Its own task: the answer never waits for the driver's cancel and drain of a silent
            # socket. Kept (``state.ready_task``, one per app) until it ends; a probe that arrives
            # while a check is still within its time joins it instead of taking a connection. The
            # check has ONE deadline, set here, and no request can cancel it.
            task = asyncio.create_task(_check(engine))
            task.add_done_callback(_retrieved)
            state.ready_task = task
            deadline = asyncio.get_running_loop().call_later(READY_TIMEOUT_S, _cut_off, task)
            task.add_done_callback(lambda _: deadline.cancel())
        done, _ = await asyncio.wait({task}, timeout=READY_TIMEOUT_S)
        if task in done:
            exc = (
                TimeoutError(f"the readiness check took over {READY_TIMEOUT_S:g} s")
                if task.cancelled()
                else task.exception()
            )
            error = exc if isinstance(exc, Exception) else None
        else:  # still running or draining: this probe's own bound is up
            error = TimeoutError(f"the readiness check took over {READY_TIMEOUT_S:g} s")
    if error is not None:
        if getattr(state, "ready_ok", True):
            state.ready_ok = False
            log.warning("readiness_changed", ready=False, exc_info=error, **error_fields(error))
        raise ApiError(
            503, "not_ready", "The database is not reachable", retry_after_header()
        ) from error
    if not getattr(state, "ready_ok", True):
        state.ready_ok = True
        log.info("readiness_changed", ready=True)
    return HealthStatus()
