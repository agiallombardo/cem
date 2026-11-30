from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class ErrorBody(BaseModel):
    code: str = Field(description="Stable machine-readable error code.", examples=["not_found"])
    message: str = Field(description="Human-readable explanation. Never echoes request input.")
    request_id: str | None = Field(
        None, description="Value of the X-Request-ID response header, for log correlation."
    )
    fields: list[str] | None = Field(
        None,
        description="422 only: the paths of the request fields that failed validation (paths only, "
        "never values; the rule each one broke is in `message`).",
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
    400: "Bad request: X-CEM-Actor missing (actor_required) or malformed (invalid_actor)",
    401: "Missing or invalid API key (unauthorized)",
    403: "The API key has the read scope only; this call needs operate (forbidden_scope)",
    404: "Not found",
    409: "Conflict with the current state",
    422: (
        "Validation error. validation_error: `message` names each failing field with the rule it "
        "broke (for example control_characters: a text value must not contain control "
        "characters) and `fields` lists the failing paths. invalid_cursor: `fields` names the "
        "cursor parameter, `message` no rule. invalid_job_request: `message` only, no `fields`. "
        "None contains a value"
    ),
    500: "Unexpected server error (internal_error, database_error)",
    503: "The database is unavailable (database_unavailable)",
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
    return out


#: Every authenticated route: bad/missing key or actor, unexpected errors, database down.
AUTHED = (400, 401, 500, 503)
