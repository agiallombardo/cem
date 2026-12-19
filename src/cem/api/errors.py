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

from cem.api.body_limit import CODE as PAYLOAD_TOO_LARGE
from cem.api.middleware import request_log
from cem.db.errors import db_error_details, is_db_unavailable
from cem.ingestion.errors import IngestError
from cem.logging import error_fields

_STATUS_CODES = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    413: PAYLOAD_TOO_LARGE,
    422: "validation_error",
    429: "rate_limited",
}


#: Seconds a client should wait before retrying a 503 (``Retry-After``). A transient outage.
UNAVAILABLE_RETRY_AFTER_S = 5
#: At most this many failing field paths are listed (and named in ``message``) in a 422, and each
#: path is clipped: a body of thousands of unknown keys must not come back as a multi-megabyte error.
MAX_REPORTED_FIELDS = 20
MAX_FIELD_PATH_LENGTH = 100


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


def retry_after_header() -> dict[str, str]:
    return {"Retry-After": str(UNAVAILABLE_RETRY_AFTER_S)}


async def _api_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, ApiError)  # noqa: S101 - narrowing for the type checker
    return error_response(
        request, exc.status_code, exc.code, exc.message, exc.headers, fields=exc.fields
    )


async def _http_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, StarletteHTTPException)  # noqa: S101
    code = _STATUS_CODES.get(exc.status_code, "http_error")
    message = exc.detail if isinstance(exc.detail, str) else "Request failed"
    headers = dict(exc.headers or {})
    if exc.status_code == 405:
        # Starlette names the methods of the first route that matched the path; merge every route's.
        allowed = _allowed_methods(request)
        if allowed:
            headers["Allow"] = ", ".join(allowed)
    return error_response(request, exc.status_code, code, message, headers)


_METHODS = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS")


def _allowed_methods(request: Request) -> list[str]:
    """Every method some route accepts for this path (so ``DELETE /ingest/jobs`` says GET and POST).
    Asks the router's own matcher once per method, so it follows included routers however FastAPI
    nests them."""
    from starlette.routing import Match

    allowed = []
    for method in _METHODS:
        scope = {**request.scope, "method": method}
        if any(route.matches(scope)[0] is Match.FULL for route in request.app.router.routes):
            allowed.append(method)
    return allowed


def _is_missing_actor(errors: Sequence[Any]) -> bool:
    from cem.api.auth import ACTOR_HEADER

    return any(
        e["type"] == "missing" and tuple(e["loc"]) == ("header", ACTOR_HEADER) for e in errors
    )


def _path(loc: Sequence[Any]) -> str:
    path = ".".join(str(p) for p in loc)
    if len(path) > MAX_FIELD_PATH_LENGTH:
        return path[:MAX_FIELD_PATH_LENGTH] + "..."
    return path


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
    all_fields = sorted({_path(e["loc"]) for e in errors})
    fields = all_fields[:MAX_REPORTED_FIELDS]
    # The message names each field with the rule that failed (pydantic's error type: ``missing``,
    # ``extra_forbidden``, ``value_error``, ...), which is a fixed name, never the value.
    wanted = set(fields)
    rules: dict[str, set[str]] = {}
    for e in errors:
        path = _path(e["loc"])
        if path in wanted:
            rules.setdefault(path, set()).add(str(e["type"]))
    shown = [f"{f} ({', '.join(sorted(rules[f]))})" for f in fields]
    message = "Invalid request: " + ", ".join(shown) if fields else "Invalid request"
    if len(all_fields) > len(fields):
        message += f" (and {len(all_fields) - len(fields)} more)"
    return error_response(request, 422, "validation_error", message, fields=fields)


#: SQLSTATE of a cancelled statement (``statement_timeout``, ``CEM_API_READ_STATEMENT_TIMEOUT_MS`` on reads).
QUERY_CANCELED = "57014"


async def _database_error(request: Request, exc: Exception) -> JSONResponse:
    unavailable = is_db_unavailable(exc)
    # A statement cancelled by the timeout is not an outage: the database answered, the query was too slow
    # (a client that retries the same request will hit it again), so it has its own code and log field.
    # Reads only: they are the routes that run under the timeout; a write keeps its outage answer.
    timed_out = (
        unavailable
        and request.method in ("GET", "HEAD")
        and db_error_details(exc)[0] == QUERY_CANCELED
    )
    # Types, SQLSTATE and frames only: str(exc) would carry the statement and its parameters.
    code = (
        "query_timeout"
        if timed_out
        else "database_unavailable"
        if unavailable
        else "database_error"
    )
    fields = request_log(request)
    fields.update(error_fields(exc))
    fields["dependency_error_code"] = fields["error_code"]  # SQLSTATE when the driver gave one
    fields["db_unavailable"] = unavailable and not timed_out
    if timed_out:
        fields["query_timeout"] = True
        # no Retry-After: the same request would be cancelled again
        return error_response(request, 503, code, "The query took too long and was cancelled")
    if unavailable:
        return error_response(
            request, 503, code, "The database is unavailable", retry_after_header()
        )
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
