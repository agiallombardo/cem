"""Request context + the one wide ``request_completed`` event (pure ASGI, never buffers a body).

This middleware is the OUTERMOST layer of the app (see ``cem.main.CemApp``): it wraps Starlette's
``ServerErrorMiddleware`` too, so an unhandled exception is caught here, logged once with its
request id and never re-raised after the response started (uvicorn would log it a second time).

Handlers enrich the event through :func:`request_log`; the middleware owns timing, status,
classification and emission.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import time
import uuid
from collections.abc import Callable
from typing import Any

import structlog
from starlette.datastructures import Headers, MutableHeaders
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from cem.logging import error_fields

REQUEST_ID_HEADER = "X-Request-ID"
_SAFE_ID = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
#: Health probes (exact prefix, so ``/api/v1/healthz`` is NOT quiet).
_QUIET_PREFIX = "/api/v1/health/"
#: Path parameters copied onto the event (ids only; validated against ``_SAFE_ID``).
_PATH_FIELDS = ("job_id", "parity_id")
#: Keys the middleware owns: a handler cannot override them through ``request_log``.
_CORE_FIELDS = frozenset(
    {"request_id", "method", "route", "status_code", "duration_ms", "outcome", "event"}
)

log = structlog.get_logger("cem.access")


def request_log(request: Request) -> dict[str, Any]:
    """The mutable dict that becomes the ``request_completed`` event (add allowlisted scalars)."""
    state: dict[str, Any] = request.scope.setdefault("state", {})
    fields: dict[str, Any] = state.setdefault("log", {})
    return fields


def classify_status(status: int) -> str:
    """Shared ``outcome`` enum: 401/403 denied, 402 declined, other 4xx client_error, 5xx failure."""
    if status >= 500:
        return "failure"
    if status in (401, 403):
        return "denied"
    if status == 402:
        return "declined"
    if status >= 400:
        return "client_error"
    return "success"


def _is_probe(scope: Scope) -> bool:
    return str(scope.get("path", "")).startswith(_QUIET_PREFIX)


def _internal_error_body(request_id: str) -> JSONResponse:
    return JSONResponse(
        {
            "error": {
                "code": "internal_error",
                "message": "Internal server error",
                "request_id": request_id,
            }
        },
        status_code=500,
    )


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self._templates: dict[Callable[..., Any], str] = {}

    def route_template(self, scope: Scope) -> str:
        """The FULL route template (``/api/v1/ingest/jobs/{job_id}``), else ``unmatched``.

        ``scope["route"].path`` is relative to the included router, so the full path is resolved
        through the app (``url_path_for`` with the parameters left as ``{name}``) once per endpoint.
        """
        endpoint = scope.get("endpoint")
        route = scope.get("route")
        if endpoint is None or route is None:
            return "unmatched"
        cached = self._templates.get(endpoint)
        if cached is not None:
            return cached
        template: str = getattr(route, "path", None) or "unmatched"
        app = scope.get("app")
        name = getattr(route, "name", None)
        if app is not None and name:
            # On NoMatchFound or an odd route, keep the route-relative path.
            with contextlib.suppress(Exception):
                params = {k: "{" + k + "}" for k in getattr(route, "param_convertors", {})}
                template = str(app.url_path_for(name, **params))
        self._templates[endpoint] = template
        return template

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        supplied = Headers(scope=scope).get(REQUEST_ID_HEADER, "")
        request_id = supplied if _SAFE_ID.fullmatch(supplied) else uuid.uuid4().hex
        state: dict[str, Any] = scope.setdefault("state", {})
        state["request_id"] = request_id
        fields: dict[str, Any] = {}
        state["log"] = fields
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(request_id=request_id)

        status = 0
        response_started = False
        disconnected = False
        cancelled = False
        failed = False

        async def receive_wrapper() -> Message:
            nonlocal disconnected
            message = await receive()
            if message["type"] == "http.disconnect":
                disconnected = True
            return message

        async def send_wrapper(message: Message) -> None:
            nonlocal status, response_started
            if message["type"] == "http.response.start":
                status = message["status"]
                response_started = True
                MutableHeaders(scope=message)[REQUEST_ID_HEADER] = request_id
            await send(message)

        started = time.perf_counter()
        try:
            await self.app(scope, receive_wrapper, send_wrapper)
        except asyncio.CancelledError:
            cancelled = True  # the client went away (or the server is shutting down)
            raise
        except Exception as exc:
            failed = True
            # Whatever ServerErrorMiddleware already did, this is the single place it is logged.
            for key, value in error_fields(exc).items():
                fields.setdefault(key, value)
            fields.setdefault("error_code", "internal_error")
            if not response_started:
                # If the client is gone this fails; the event below still records the request.
                with contextlib.suppress(Exception):
                    await _internal_error_body(request_id)(scope, receive_wrapper, send_wrapper)
            # Never re-raise: uvicorn would log the same failure again with its own traceback.
        finally:
            # Logging must never mask the request outcome.
            with contextlib.suppress(Exception):
                self._emit(
                    scope, fields, request_id, status, started, cancelled or disconnected, failed
                )
            structlog.contextvars.clear_contextvars()

    def _emit(
        self,
        scope: Scope,
        fields: dict[str, Any],
        request_id: str,
        status: int,
        started: float,
        gone: bool,
        failed: bool = False,
    ) -> None:
        if status == 0 and gone:
            outcome = "cancelled"
        elif status == 0:
            status, outcome = 500, "failure"  # nothing was sent and nothing cancelled us
        elif failed:
            outcome = "failure"  # the response had started (status kept), then the app raised
        else:
            outcome = classify_status(status)
        route = self.route_template(scope)
        event: dict[str, Any] = {k: v for k, v in fields.items() if k not in _CORE_FIELDS}
        for name, value in (scope.get("path_params") or {}).items():
            if name in _PATH_FIELDS and isinstance(value, str) and _SAFE_ID.fullmatch(value):
                event.setdefault(name, value)
        event.update(
            request_id=request_id,
            method=scope["method"],
            route=route,
            duration_ms=round((time.perf_counter() - started) * 1000, 1),
            outcome=outcome,
        )
        if outcome != "cancelled" or status:
            event["status_code"] = status
        if outcome == "failure" and "error_code" not in event:
            event["error_code"] = f"http_{status}"
        # Level follows impact on the operation: a returned 4xx is not an error.
        if _is_probe(scope) and status != 500 and not failed:
            level = logging.DEBUG
        elif outcome == "failure":
            level = logging.ERROR
        else:
            level = logging.INFO
        log.log(level, "request_completed", **event)
