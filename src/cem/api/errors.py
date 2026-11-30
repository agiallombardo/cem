"""One error shape for every failure: ``{"error": {"code", "message", "request_id"}}``.

Database errors map to 503 (unreachable / timed out) or 500 (anything else) with a generic message;
the SQL, its parameters and the driver text are never returned (and never logged). A handled
failure is attached to the request's wide event (``request_log``) instead of being logged a second
time; ``cem.api.middleware`` emits that one event.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError
from starlette.exceptions import HTTPException as StarletteHTTPException

from cem.api.middleware import request_log
from cem.db.errors import is_db_unavailable
from cem.ingestion.errors import IngestError
from cem.logging import error_fields

_STATUS_CODES = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    422: "validation_error",
    429: "rate_limited",
}


class ApiError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        headers: dict[str, str] | None = None,
        fields: list[str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.headers = headers
        self.fields = fields


def request_id_of(request: Request) -> str | None:
    value = getattr(request.state, "request_id", None)
    return value if isinstance(value, str) else None


def error_response(
    request: Request,
    status_code: int,
    code: str,
    message: str,
    headers: dict[str, str] | None = None,
    **extra: Any,
) -> JSONResponse:
    """``extra`` keys (``fields``, ``active_job_id``) are added to the error object when not None."""
    request_log(request)["error_code"] = code
    error: dict[str, Any] = {"code": code, "message": message, "request_id": request_id_of(request)}
    error.update({k: v for k, v in extra.items() if v is not None})
    body: dict[str, Any] = {"error": error}
    return JSONResponse(body, status_code=status_code, headers=headers)


async def _api_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, ApiError)  # noqa: S101 - narrowing for the type checker
    return error_response(
        request, exc.status_code, exc.code, exc.message, exc.headers, fields=exc.fields
    )


async def _http_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, StarletteHTTPException)  # noqa: S101
    code = _STATUS_CODES.get(exc.status_code, "http_error")
    message = exc.detail if isinstance(exc.detail, str) else "Request failed"
    return error_response(request, exc.status_code, code, message, dict(exc.headers or {}))


def _is_missing_actor(errors: Sequence[Any]) -> bool:
    from cem.api.auth import ACTOR_HEADER

    return any(
        e["type"] == "missing" and tuple(e["loc"]) == ("header", ACTOR_HEADER) for e in errors
    )


async def _validation_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, RequestValidationError)  # noqa: S101
    errors = exc.errors()
    if _is_missing_actor(errors):
        # Declared required in OpenAPI, but the contract is a 400 with its own code.
        from cem.api.auth import ACTOR_HEADER, audit_auth_denied

        audit_auth_denied(request, "bad_actor_header")
        return error_response(
            request, 400, "actor_required", f"{ACTOR_HEADER} is required on write requests"
        )
    # Field locations and rule names only: never echo the submitted input back.
    fields = sorted({".".join(str(p) for p in e["loc"]) for e in errors})
    # The message names each field with the rule that failed (pydantic's error type: ``missing``,
    # ``extra_forbidden``, ``value_error``, ...), which is a fixed name, never the value.
    rules: dict[str, set[str]] = {}
    for e in errors:
        rules.setdefault(".".join(str(p) for p in e["loc"]), set()).add(str(e["type"]))
    shown = [f"{f} ({', '.join(sorted(rules[f]))})" for f in fields]
    message = "Invalid request: " + ", ".join(shown) if fields else "Invalid request"
    return error_response(request, 422, "validation_error", message, fields=fields)


async def _database_error(request: Request, exc: Exception) -> JSONResponse:
    unavailable = is_db_unavailable(exc)
    # Types, SQLSTATE and frames only: str(exc) would carry the statement and its parameters.
    code = "database_unavailable" if unavailable else "database_error"
    fields = request_log(request)
    fields.update(error_fields(exc))
    fields["dependency_error_code"] = fields["error_code"]  # SQLSTATE when the driver gave one
    fields["db_unavailable"] = unavailable
    if unavailable:
        return error_response(request, 503, code, "The database is unavailable")
    return error_response(request, 500, code, "A database error occurred")


async def _ingest_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, IngestError)  # noqa: S101
    retry_after = getattr(exc, "retry_after_s", None)  # JobBusyError: a transient 409
    return error_response(
        request,
        exc.status_code,
        exc.code,
        str(exc),
        {"Retry-After": str(retry_after)} if retry_after is not None else None,
        active_job_id=getattr(exc, "active_job_id", None),
    )


async def _unhandled(request: Request, exc: Exception) -> JSONResponse:
    # ServerErrorMiddleware sends this response and then re-raises; the outermost
    # RequestContextMiddleware logs the failure once (type, code, frames: never the message).
    request_log(request).update(error_fields(exc))
    return error_response(request, 500, "internal_error", "Internal server error")


def register_exception_handlers(app: FastAPI) -> None:
    app.add_exception_handler(ApiError, _api_error)
    app.add_exception_handler(StarletteHTTPException, _http_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
    app.add_exception_handler(IngestError, _ingest_error)
    app.add_exception_handler(SQLAlchemyError, _database_error)
    app.add_exception_handler(Exception, _unhandled)
