"""Application factory: ``uvicorn cem.main:create_app --factory``."""

from __future__ import annotations

import queue
import sys
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, NoReturn

import structlog
from fastapi import FastAPI
from fastapi.routing import APIRoute
from starlette.types import ASGIApp, Receive, Scope, Send

from cem import __version__
from cem.api.body_limit import BodyLimitMiddleware
from cem.api.errors import register_exception_handlers
from cem.api.middleware import RequestContextMiddleware
from cem.api.router import api_router
from cem.config import Settings, api_fallback_reason, get_settings_or_exit
from cem.db.engine import (
    ROLE_CHECK_DEADLINE_S,
    api_url_is_set,
    create_api_check_engine,
    create_api_engine,
)
from cem.db.roles import ROLE_CHECK_FAILED, RoleCheck, RoleGuard, startup_role_check
from cem.ingestion.registry import load_sources
from cem.logging import configure_logging, error_fields

API_PREFIX = "/api/v1"


def operation_id(route: APIRoute) -> str:
    """Stable operationId: ``<tag>_<function name>`` (e.g. ``ingest_start_job``). Clients generated
    from the schema keep their method names unless a route function is renamed."""
    tag = str(route.tags[0]) if route.tags else "default"
    return f"{tag}_{route.name}"


class CemApp(FastAPI):
    """FastAPI with the request-context middleware as the OUTERMOST ASGI layer.

    ``add_middleware`` would put it inside Starlette's ``ServerErrorMiddleware``, which re-raises an
    unhandled exception after replying; uvicorn then logs it again. Wrapping the whole app lets the
    middleware log the failure once and swallow the re-raise.
    """

    request_context: ASGIApp | None = None

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.request_context is None:
            await self.dispatch(scope, receive, send)
        else:
            await self.request_context(scope, receive, send)

    async def dispatch(self, scope: Scope, receive: Receive, send: Send) -> None:
        await super().__call__(scope, receive, send)


def _refuse(log: Any, setting: str, reason: str, line: str, **fields: object) -> NoReturn:
    """Refuse to start: value-free stderr lines, one critical ``startup_failed`` log, exit 2."""
    log.critical("startup_failed", setting=setting, reason=reason, **fields)
    print("error: invalid configuration", file=sys.stderr)
    print(line, file=sys.stderr)
    raise SystemExit(2)


def _role_check_work(settings: Settings) -> RoleCheck:
    engine = create_api_check_engine(settings)
    try:
        return startup_role_check(engine)
    finally:
        engine.dispose()


def _run_role_check(settings: Settings) -> RoleCheck:
    """The startup check on a throwaway sync engine, under ONE overall deadline
    (``ROLE_CHECK_DEADLINE_S``): DNS, connect and both queries run in a worker thread, because libpq
    bounds none of them as a whole. On timeout the check counts as unreachable (skipped). The worker
    is a daemon thread (never joined), so a hung DNS/connect cannot delay interpreter exit; if it
    ever finishes it still disposes its own engine. An exception in the worker is re-raised here."""
    results: queue.Queue[RoleCheck | BaseException] = queue.Queue(maxsize=1)

    def worker() -> None:
        try:
            results.put(_role_check_work(settings))
        except BaseException as exc:
            results.put(exc)

    threading.Thread(target=worker, name="cem-role-check", daemon=True).start()
    try:
        outcome = results.get(timeout=ROLE_CHECK_DEADLINE_S)
    except queue.Empty:
        return RoleCheck(skipped=True, error=TimeoutError("TimeoutError"))
    if isinstance(outcome, BaseException):
        raise outcome
    return outcome


def _handle_role_check(log: Any, check: RoleCheck, enforce: bool) -> None:
    """An owner-like role, or a check that failed for a reason other than connectivity: refuse
    (exit 2) when ``enforce``, else warn."""
    failed = check.reason == ROLE_CHECK_FAILED
    extra = {} if check.error is None else error_fields(check.error, error_code=ROLE_CHECK_FAILED)
    if enforce:
        what = (
            "the check of the role the API connects as failed"
            if failed
            else f"connects as a role with owner rights ({check.reason})"
        )
        _refuse(
            log,
            "CEM_API_DATABASE_URL",
            ROLE_CHECK_FAILED if failed else "owner_rights",
            f"  CEM_API_DATABASE_URL: {what}; the API must connect as its own role "
            "(cem db api-role grant), or set CEM_API_DATABASE_URL_FALLBACK=allow to run as the owner",
            **extra,
        )
    if failed:
        log.warning("api_role_check_skipped", **extra)
    else:
        log.warning(
            "api_db_url_fallback",
            reason="owner_rights",
            right=check.reason,
            hint="the API connects as a role with owner rights; set CEM_API_DATABASE_URL "
            "to a role granted by `cem db api-role grant`",
        )


def create_app(settings: Settings | None = None, *, configure_logs: bool = True) -> FastAPI:
    settings = settings or get_settings_or_exit()
    if configure_logs:
        configure_logging(
            settings.log_level,
            settings.log_json,
            service="cem-api",
            version=__version__,
            environment=settings.environment,
        )
    log = structlog.get_logger(__name__)
    if not settings.api_key_entries:
        log.warning(
            "no_api_keys_configured",
            hint="CEM_API_KEYS is empty: every authenticated call is refused (401); set "
            "name:scope:secret entries",
        )
    reason = api_fallback_reason(settings)
    enforce = not settings.is_dev and settings.api_database_url_fallback != "allow"
    role_skipped = False
    if reason is not None:
        # Value-free. The API then runs with the owner's rights (everything the worker may do).
        if enforce:
            _refuse(
                log,
                "CEM_API_DATABASE_URL",
                reason,
                "  CEM_API_DATABASE_URL: "
                + (
                    "is unset"
                    if reason == "unset"
                    else "names the same role and database as CEM_DATABASE_URL"
                )
                + "; the API must connect as its own role (cem db api-role grant) outside "
                "CEM_ENVIRONMENT=dev, or set CEM_API_DATABASE_URL_FALLBACK=allow to run as the owner",
            )
        log.warning(
            "api_db_url_fallback",
            reason=reason,
            hint="the API connects as the owner (CEM_DATABASE_URL); set CEM_API_DATABASE_URL to a "
            "role granted by `cem db api-role grant`",
        )
    else:
        # A separate API URL is set: ask the database which role it really is, BEFORE serving (this
        # runs in the app factory, so a refusal is a clean exit 2, not a lifespan traceback).
        check = _run_role_check(settings)
        if check.skipped:
            # Unreachable at start (the engine is lazy; the API may start while the database is
            # briefly down): the pool re-checks on its first connection (see the lifespan).
            extra = (
                {}
                if check.error is None
                else error_fields(check.error, error_code=ROLE_CHECK_FAILED)
            )
            log.warning("api_role_check_skipped", **extra)
            role_skipped = True
        elif check.reason is not None:
            _handle_role_check(log, check, enforce)
    for key in settings.api_key_entries.values():
        if key.legacy:
            log.warning(
                "api_key_without_scope_is_read_only",
                app=key.name,
                hint="write CEM_API_KEYS entries as name:scope:secret (read | operate)",
            )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        load_sources(
            modules=settings.source_modules()
        )  # registers loaders so job requests can be validated
        try:
            engine = create_api_engine(settings)  # lazy: connects on first use
        except Exception as exc:
            # Value-free: the driver's message can quote part of the database URL (a password).
            log.critical(
                "startup_failed",
                setting="CEM_API_DATABASE_URL" if api_url_is_set(settings) else "CEM_DATABASE_URL",
                **error_fields(exc, error_code="engine_unavailable"),
            )
            raise RuntimeError("could not create the database engine") from None
        if role_skipped:
            # The startup check could not reach the database: check the first connection the pool
            # opens (and refuse every connection if it is owner-like).
            RoleGuard(enforce=enforce).install(engine)
        app.state.engine = engine
        log.info("startup")
        try:
            yield
        finally:
            await engine.dispose()
            log.info("shutdown")

    app = CemApp(
        title="CEM API",
        version=__version__,
        description="API over the CEM hub. Consumed by separate apps; no UI is served here.",
        lifespan=lifespan,
        generate_unique_id_function=operation_id,
        # Interactive docs and the schema are for development only.
        docs_url="/docs" if settings.is_dev else None,
        redoc_url="/redoc" if settings.is_dev else None,
        openapi_url="/openapi.json" if settings.is_dev else None,
    )
    app.state.settings = settings
    app.request_context = RequestContextMiddleware(BodyLimitMiddleware(app.dispatch))
    register_exception_handlers(app)
    app.include_router(api_router, prefix=API_PREFIX)
    return app
