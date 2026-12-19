"""Application factory: ``uvicorn cem.main:create_app --factory``."""

from __future__ import annotations

import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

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
from cem.db.engine import api_url_is_set, create_api_engine
from cem.db.roles import owner_like_reason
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
    if reason is not None:
        # Value-free. The API then runs with the owner's rights (everything the worker may do).
        if not settings.is_dev and settings.api_database_url_fallback != "allow":
            lines = [
                "error: invalid configuration",
                "  CEM_API_DATABASE_URL: "
                + (
                    "is unset"
                    if reason == "unset"
                    else "names the same role and database as CEM_DATABASE_URL"
                )
                + "; the API must connect as its own role (cem db api-role grant) outside "
                "CEM_ENVIRONMENT=dev, or set CEM_API_DATABASE_URL_FALLBACK=allow to run as the owner",
            ]
            log.critical("startup_failed", setting="CEM_API_DATABASE_URL", reason=reason)
            for line in lines:
                print(line, file=sys.stderr)
            raise SystemExit(2)
        log.warning(
            "api_db_url_fallback",
            reason=reason,
            hint="the API connects as the owner (CEM_DATABASE_URL); set CEM_API_DATABASE_URL to a "
            "role granted by `cem db api-role grant`",
        )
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
        if reason is None:
            # A separate API URL is set; ask the database which role it really is. Fail-open ONLY
            # for connectivity (the engine is lazy, the API must start while the database is
            # briefly down); a positive owner-like result is never fail-open.
            try:
                owner_like = await owner_like_reason(engine)
            except Exception as exc:
                log.warning(
                    "api_role_check_skipped", **error_fields(exc, error_code="role_check_failed")
                )
                owner_like = None
            if owner_like is not None:
                if not settings.is_dev and settings.api_database_url_fallback != "allow":
                    log.critical(
                        "startup_failed", setting="CEM_API_DATABASE_URL", reason="owner_rights"
                    )
                    print("error: invalid configuration", file=sys.stderr)
                    print(
                        f"  CEM_API_DATABASE_URL: connects as a role with owner rights "
                        f"({owner_like}); the API must connect as its own role "
                        "(cem db api-role grant), or set CEM_API_DATABASE_URL_FALLBACK=allow "
                        "to run as the owner",
                        file=sys.stderr,
                    )
                    await engine.dispose()
                    raise SystemExit(2)
                log.warning(
                    "api_db_url_fallback",
                    reason="owner_rights",
                    hint="the API connects as a role with owner rights; set CEM_API_DATABASE_URL "
                    "to a role granted by `cem db api-role grant`",
                )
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
