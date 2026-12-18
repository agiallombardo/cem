"""API authentication scaffold.

Calling apps (dashboards, steward screens, the cost form) authenticate with a Bearer API key from
``CEM_API_KEYS``. The key identifies the APP and its scope: ``read`` (reads only) or ``operate``
(reads and writes). The signed-in PERSON is named by the ``X-CEM-Actor`` header; the audit actor
(``cem.actor``, ``requested_by``) is ``<app>/<person>``, e.g. ``steward-ui/alice``. Writes require
the header; on reads it is optional and the actor defaults to the app name.

Trust boundary: only the app half is authenticated (by its API key). The person half is the calling
app's assertion from ``X-CEM-Actor``; CEM does not verify it and trusts the app to authenticate its
own users.

TODO(entra): replace ``authenticate_app`` with validation of an Entra ID access token or a managed
identity (verify issuer/audience/signature against the tenant JWKS, map the app registration or
managed-identity object id to the ``app`` name and scope). Keep the ``Caller`` shape so nothing
downstream changes, and keep requiring ``X-CEM-Actor`` for the human actor.
"""

from __future__ import annotations

import hmac
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Header, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from cem.api.errors import ApiError
from cem.api.middleware import request_log
from cem.audit_actor import MAX_ACTOR_LENGTH, max_person_length, person_problem
from cem.config import ApiKey, Scope, Settings
from cem.logging import audit_event

ACTOR_HEADER = "X-CEM-Actor"

_bearer = HTTPBearer(
    auto_error=False,
    scheme_name="BearerAuth",
    description="An app API key: `Authorization: Bearer <secret>`. Scope read or operate.",
)


@dataclass(frozen=True, slots=True)
class AppIdentity:
    name: str  # which calling app (the API key's name)
    scope: Scope


@dataclass(frozen=True, slots=True)
class Caller:
    app: str  # which calling app (the API key's name)
    person: str | None  # the signed-in person (X-CEM-Actor); None on a read that omitted it
    scope: Scope = "read"

    @property
    def actor(self) -> str:
        """The audit actor: ``<app>/<person>``, or just the app when no person is named."""
        return f"{self.app}/{self.person}" if self.person else self.app


def _unauthorized(message: str) -> ApiError:
    return ApiError(401, "unauthorized", message, headers={"WWW-Authenticate": "Bearer"})


def audit_auth_denied(request: Request, reason: str) -> None:
    """Audit event for a refused call. ``reason``: invalid_key | missing_key | forbidden_scope |
    bad_actor_header. Never carries the token or the actor value."""
    app = getattr(request.state, "app", None)
    known: dict[str, str] = {"app": app} if isinstance(app, str) else {}
    request_id = getattr(request.state, "request_id", None)
    event_id = audit_event(
        "auth_denied",
        category="authentication",
        outcome="denied",
        reason=reason,
        request_id=request_id if isinstance(request_id, str) else None,
        **known,
    )
    request_log(request)["audit_event_id"] = event_id


def authenticate_key(settings: Settings, token: str) -> ApiKey | None:
    """Return the key matching ``token``, comparing against every key in constant time."""
    supplied = token.encode("utf-8")
    matched: ApiKey | None = None
    for key in settings.api_key_entries.values():
        if hmac.compare_digest(supplied, key.secret.encode("utf-8")):
            matched = key
    return matched


def authenticate_app(settings: Settings, token: str) -> str | None:
    """Return the app name owning ``token`` (TODO(entra): replace with token validation)."""
    key = authenticate_key(settings, token)
    return key.name if key else None


def require_app(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
) -> AppIdentity:
    settings: Settings = request.app.state.settings
    if credentials is None or not credentials.credentials:
        audit_auth_denied(request, "missing_key")
        raise _unauthorized("Missing bearer token")
    key = authenticate_key(settings, credentials.credentials)
    if key is None:
        audit_auth_denied(request, "invalid_key")
        raise _unauthorized("Invalid API key")
    request.state.app = key.name
    request_log(request).update(app=key.name, scope=key.scope)
    return AppIdentity(key.name, key.scope)


def require_operate(
    request: Request, app: Annotated[AppIdentity, Depends(require_app)]
) -> AppIdentity:
    """Write routes: the key must carry the ``operate`` scope."""
    if app.scope != "operate":
        audit_auth_denied(request, "forbidden_scope")
        raise ApiError(
            403,
            "forbidden_scope",
            f"This API key has the '{app.scope}' scope; 'operate' is required",
        )
    return app


def _clean_actor_audited(request: Request, value: str, app: str) -> str:
    try:
        return clean_actor(value, app)
    except ApiError:
        audit_auth_denied(request, "bad_actor_header")
        raise


def clean_actor(value: str, app: str | None = None) -> str:
    """Validate the ``X-CEM-Actor`` value (Starlette decodes header bytes as latin-1).

    Re-decodes the bytes as UTF-8 so a non-ASCII name arrives intact; refuses invalid UTF-8,
    control and format characters and blanks. The audit actor is ``<app>/<person>`` and must fit
    200 characters, so with ``app`` the person may use ``200 - len(app) - 1``: a longer one is
    refused (400), never clipped.
    """
    try:
        decoded = value.encode("latin-1").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        raise ApiError(400, "invalid_actor", f"{ACTOR_HEADER} must be valid UTF-8") from None
    actor = decoded.strip()
    problem = person_problem(actor, app)
    if problem:
        raise ApiError(400, "invalid_actor", f"{ACTOR_HEADER} {problem}")
    return actor


_ActorDoc = Header(
    alias=ACTOR_HEADER,
    description="The signed-in person; recorded in the audit log as '<app>/<person>'. At most "
    f"{MAX_ACTOR_LENGTH} - len(app) - 1 characters (the whole actor is at most {MAX_ACTOR_LENGTH}); "
    "a longer value is refused (400 invalid_actor), never clipped.",
    json_schema_extra={"minLength": 1, "maxLength": max_person_length(None)},
)


def read_caller(
    request: Request,
    app: Annotated[AppIdentity, Depends(require_app)],
    x_cem_actor: Annotated[str | None, _ActorDoc] = None,
) -> Caller:
    """Reads: the actor header is optional; without it the actor is the calling app."""
    person = (
        _clean_actor_audited(request, x_cem_actor, app.name) if x_cem_actor is not None else None
    )
    return Caller(app=app.name, person=person, scope=app.scope)


def operate_read_caller(
    request: Request,
    app: Annotated[AppIdentity, Depends(require_operate)],
    x_cem_actor: Annotated[str | None, _ActorDoc] = None,
) -> Caller:
    """Reads that need the ``operate`` scope (they name the people who acted): the actor header is
    optional, as on every read."""
    person = (
        _clean_actor_audited(request, x_cem_actor, app.name) if x_cem_actor is not None else None
    )
    return Caller(app=app.name, person=person, scope=app.scope)


def write_caller(
    request: Request,
    app: Annotated[AppIdentity, Depends(require_operate)],
    x_cem_actor: Annotated[str, _ActorDoc],
) -> Caller:
    """Writes: needs the ``operate`` scope and a named person, so the audit log records a real
    actor. The header is declared REQUIRED in OpenAPI; a missing one is turned into the 400
    ``actor_required`` by the validation handler (see ``cem.api.errors``)."""
    person = _clean_actor_audited(request, x_cem_actor, app.name)
    return Caller(app=app.name, person=person, scope=app.scope)


ReadCaller = Annotated[Caller, Depends(read_caller)]
OperateReadCaller = Annotated[Caller, Depends(operate_read_caller)]
WriteCaller = Annotated[Caller, Depends(write_caller)]
