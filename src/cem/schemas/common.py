from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class ErrorBody(BaseModel):
    code: str = Field(description="Stable machine-readable error code.", examples=["not_found"])
    message: str = Field(
        description="Human-readable explanation. Names fields and rules, and may repeat a short "
        "(clipped to 100 characters) identifier from the request such as a feed name or job id; "
        "never any other request value (no body text, no watermark, no secret)."
    )
    request_id: str | None = Field(
        None, description="Value of the X-Request-ID response header, for log correlation."
    )
    fields: list[str] | None = Field(
        None,
        description="422 only: the paths of the request fields that failed validation (paths only, "
        "never values; the rule each one broke is in `message`). At most 20 are listed; a path "
        "over 100 characters is clipped and ends in `...` (it is then not a real path), and "
        "`message` ends `(and N more)` when there were more.",
        examples=[["body.window_from", "query.limit"]],
    )
    active_job_id: int | None = Field(
        None,
        description="409 conflicting_active_job only: the job already active in the same lane.",
    )


class ErrorResponse(BaseModel):
    """The one error shape every non-2xx response uses."""

    error: ErrorBody


class HealthStatus(BaseModel):
    status: Literal["ok"] = "ok"


_DESCRIPTIONS: dict[int, str] = {
    400: (
        "Bad request: X-CEM-Actor missing (actor_required) or malformed (invalid_actor), or a "
        "body the JSON parser cannot read at all (bad_request: invalid UTF-8, nesting thousands "
        "deep, a number of thousands of digits). Ordinary invalid JSON is a 422"
    ),
    401: "Missing or invalid API key (unauthorized)",
    403: "The API key has the read scope only; this call needs operate (forbidden_scope)",
    404: "Not found",
    409: "Conflict with the current state",
    422: (
        "Validation error. validation_error: `message` names each failing field with the rule it "
        "broke (for example control_characters: a text value must not contain control "
        "characters) and `fields` lists the failing paths (at most 20, each clipped to 100 characters "
        "and ending in `...` when clipped; `message` ends `(and N more)` when there were more). invalid_cursor: `fields` names the "
        "cursor parameter, `message` no rule. invalid_job_request: `message` only, no `fields`. "
        "None contains a value"
    ),
    413: "The request body is larger than 1 MiB (payload_too_large); nothing was done",
    500: "Unexpected server error (internal_error, database_error)",
    502: "An upstream service the call depends on failed (agent_upstream_error)",
    503: (
        "The database is unavailable (database_unavailable; retry after the Retry-After header), or a "
        "GET/HEAD read ran longer than the statement timeout and was cancelled (query_timeout; no "
        "Retry-After: the same request would be cancelled again)"
    ),
}


def errors(*codes: int, **descriptions: str) -> dict[int | str, dict[str, Any]]:
    """OpenAPI ``responses`` for the listed error statuses, each in the shared error shape.

    Pass ``s404="..."`` / ``s409="..."`` to say which codes that route can actually return.
    """
    out: dict[int | str, dict[str, Any]] = {}
    for code in codes:
        out[code] = {
            "model": ErrorResponse,
            "description": descriptions.get(f"s{code}", _DESCRIPTIONS[code]),
        }
        if code == 503:
            out[code]["headers"] = {
                "Retry-After": {
                    "description": "Sent with database_unavailable / not_ready; absent on query_timeout.",
                    "schema": {"type": "integer", "minimum": 0},
                }
            }
    return out


#: Every authenticated route: bad/missing key or actor, unexpected errors, database down.
AUTHED = (400, 401, 500, 503)
