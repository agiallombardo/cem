"""structlog configuration: one-line JSON events, UTC timestamps, deploy context on every event.

Rules (see skills/logging-best-practices): constant message plus fields; never log payloads,
SQL parameters, query strings or secrets. Exceptions are reduced to value-free fields by
:func:`error_fields`; :func:`redact_processor` is the last-line backstop before rendering.
"""

from __future__ import annotations

import functools
import logging
import os
import re
import socket
import sys
import traceback
import uuid
from collections.abc import Sequence
from typing import IO, Any
from urllib.parse import urlsplit, urlunsplit

import structlog
from structlog.typing import EventDict, Processor

REDACTED = "[REDACTED]"
TRUNCATED = "[TRUNCATED]"
MAX_FRAMES = 15
MAX_CAUSES = 5
MAX_REDACT_DEPTH = 8
MAX_STRING_LENGTH = 4096

audit_log = structlog.get_logger("cem.audit")


# ---- value-free error fields ------------------------------------------------------------------


def _frames(exc: BaseException) -> list[str]:
    """``file:line:function`` of the innermost frames: no source text, locals or message."""
    frames = traceback.extract_tb(exc.__traceback__)[-MAX_FRAMES:]
    return [f"{f.filename}:{f.lineno}:{f.name}" for f in frames]


def _chain(exc: BaseException) -> list[BaseException]:
    """``exc`` then each ``__cause__`` / ``__context__`` (cycle-safe)."""
    chain: list[BaseException] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        chain.append(current)
        if current.__cause__ is not None:
            current = current.__cause__
        elif not current.__suppress_context__:
            current = current.__context__
        else:
            current = None
    return chain


def _derive_code(exc: BaseException) -> str:
    code = getattr(exc, "code", None)
    status = getattr(exc, "status_code", None)
    if isinstance(code, str) and code and isinstance(status, int):
        return code  # IngestError / ApiError: a stable domain code
    sqlstate = getattr(getattr(exc, "orig", exc), "sqlstate", None)
    if isinstance(sqlstate, str) and sqlstate:
        return sqlstate
    if isinstance(status, int):
        return str(status)
    return type(exc).__name__


def error_fields(exc: BaseException, *, error_code: str | None = None) -> dict[str, object]:
    """Value-free fields describing ``exc``: types, a stable code and traceback frames.

    Never the message, locals or source lines (they can carry SQL parameters, keys or request
    data). ``causes`` walks ``__cause__`` / ``__context__`` (at most 5: the first four plus the
    root).
    """
    chain = _chain(exc)
    causes = chain[1:]
    if len(causes) > MAX_CAUSES:
        causes = [*causes[: MAX_CAUSES - 1], causes[-1]]
    return {
        "error_type": type(exc).__name__,
        "root_error_type": type(chain[-1]).__name__,
        "error_code": error_code or _derive_code(exc),
        "frames": _frames(exc),
        "causes": [{"type": type(c).__name__, "frames": _frames(c)} for c in causes],
    }


def _exception_of(value: object) -> BaseException | None:
    if value is True:
        return sys.exc_info()[1]
    if isinstance(value, BaseException):
        return value
    if isinstance(value, tuple) and len(value) == 3 and isinstance(value[1], BaseException):
        return value[1]
    return None


def safe_exception_fields(_logger: object, _method: str, event_dict: EventDict) -> EventDict:
    """Replace ``exc_info`` with :func:`error_fields` (type, code, frames, cause chain)."""
    if "exc_info" not in event_dict:
        return event_dict
    exc = _exception_of(event_dict.pop("exc_info"))
    if exc is not None:
        for key, value in error_fields(exc).items():
            event_dict.setdefault(key, value)
    return event_dict


# ---- redaction backstop -----------------------------------------------------------------------
# Key matching ported from skills/logging-best-practices/scripts/redact_keys.py.

_ALWAYS = {"ssn", "passport", "national", "government", "iban", "dob", "mrn"}
_ALWAYS_PHRASES = [
    ("tax", "id"),
    ("tax", "number"),
    ("routing", "number"),
    ("account", "number"),
    ("social", "security"),
    ("date", "of", "birth"),
    ("birth", "date"),
    ("medical", "record"),
    ("card", "number"),
    ("cc", "number"),
    ("database", "url"),
    ("database", "uri"),
]
_NOUNS = {
    "password", "passwd", "pwd", "passphrase", "pass", "secret", "token", "jwt", "bearer",
    "authorization", "auth", "cookie", "session", "sessionid", "sid", "signature", "credential",
    "credentials", "dsn", "pan", "cvv", "cvc", "otp", "pin", "apikey",
}  # fmt: skip
_PHRASES = [
    ("api", "key"),
    ("access", "key"),
    ("secret", "key"),
    ("private", "key"),
    ("signing", "key"),
    ("encryption", "key"),
    ("client", "secret"),
    ("connection", "string"),
    ("auth", "code"),
    ("authorization", "code"),
    ("verification", "code"),
    ("mfa", "code"),
    ("recovery", "code"),
]
_SAFE_LAST = {
    "id", "ids", "type", "kind", "count", "length", "provider", "method", "brand", "last4", "at",
    "version", "policy", "present", "enabled", "required", "ttl", "status", "scope", "scopes",
}  # fmt: skip
_SAFE_PHRASES = [
    (w, "tokens")
    for w in (
        "input", "output", "total", "max", "prompt", "completion", "cached", "reasoning", "used",
        "remaining",
    )
]  # fmt: skip
_KNOWN = _NOUNS | _SAFE_LAST | _ALWAYS | {w for p in _PHRASES + _ALWAYS_PHRASES for w in p}
_SEGMENT = re.compile(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+|[A-Z]+|\d+[a-z]*")
_SPLIT = re.compile(r"[_.\-\s]+")

# Value patterns: our API key format ``name:scope:secret``, bearer tokens, JWTs.
_VALUE_PATTERNS = (
    re.compile(r"[A-Za-z0-9._-]{1,64}:(?:read|operate):[^\s,]{8,}"),
    re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}"),
    re.compile(r"eyJ[\w-]+\.[\w-]+\.[\w-]+"),
)
_URL_VALUE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")
# URL userinfo anywhere in a string (``postgresql+psycopg://user:pw@host``, ``(redis://:pw@h)``):
# the text after ``://`` up to the LAST ``@`` before the next whitespace when it has the
# ``user:password`` shape (a password can hold ``#``, ``?``, ``/`` or ``@`` itself, so the authority
# cannot be delimited any earlier); a user-only userinfo ends at the first ``@`` before any ``/``,
# ``?`` or ``#`` (so an ``@`` in a plain path is left alone). A ``host:port/a@b`` URL is
# over-redacted (fails closed). No ``\b``: ``url_postgresql://`` must match too.
_URL_USERINFO = re.compile(r"(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*://)(?:[^\s/?#@:]*:\S*|[^\s/?#@]*)@")


def _singular(seg: str) -> str:
    if seg.endswith("s") and seg[:-1] in _KNOWN:
        return seg[:-1]
    if len(seg) > 3 and seg.endswith("ies"):
        return seg[:-3] + "y"
    if len(seg) > 3 and seg.endswith("s") and not seg.endswith("ss"):
        return seg[:-1]
    return seg


def _segments(path: tuple[str, ...]) -> list[str]:
    out: list[str] = []
    for key in path:
        for part in _SPLIT.split(key):
            out += [w.lower() for w in _SEGMENT.findall(part)]
    return out


def _has_phrase(segs: list[str], phrases: Sequence[tuple[str, ...]]) -> bool:
    return any(
        tuple(segs[i : i + len(p)]) == p for p in phrases for i in range(len(segs) - len(p) + 1)
    )


@functools.lru_cache(maxsize=4096)
def sensitive_key(path: tuple[str, ...]) -> bool:
    """True when the value at this key path must be redacted whole. Memoised on the path: every
    event re-asks for the same few keys."""
    raw = _segments(path)
    if not raw or _has_phrase(raw, _SAFE_PHRASES):
        return False
    segs = [_singular(x) for x in raw]
    if _ALWAYS & set(segs) or _has_phrase(segs, _ALWAYS_PHRASES):
        return True
    if _NOUNS & set(segs) or _has_phrase(segs, _PHRASES):
        return segs[-1] not in _SAFE_LAST
    return False


def _scrub_string(value: str) -> str:
    if len(value) > MAX_STRING_LENGTH:
        value = value[:MAX_STRING_LENGTH] + TRUNCATED
    # Userinfo first, before urlsplit: a password with '#', '?' or '/' would otherwise be split off
    # as path / query / fragment and survive.
    value = _URL_USERINFO.sub(r"\g<scheme>", value)
    if _URL_VALUE.match(value):  # a bare URL value: no query or fragment either
        try:
            parts = urlsplit(value)
            value = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
        except ValueError:
            return REDACTED
    for pattern in _VALUE_PATTERNS:
        value = pattern.sub(REDACTED, value)
    return value


def _redact(path: tuple[str, ...], value: Any, depth: int, seen: frozenset[int]) -> Any:
    if path and sensitive_key(path):
        return REDACTED
    if isinstance(value, str):
        return _scrub_string(value)
    if isinstance(value, dict | list | tuple | set | frozenset):
        if depth >= MAX_REDACT_DEPTH or id(value) in seen:
            return TRUNCATED
        seen = seen | {id(value)}
        if isinstance(value, dict):
            return {str(k): _redact((*path, str(k)), v, depth + 1, seen) for k, v in value.items()}
        return [_redact(path, v, depth + 1, seen) for v in value]
    return value


def redact_processor(_logger: object, _method: str, event_dict: EventDict) -> EventDict:
    """Defense in depth: mask values of secret-looking keys and secret-looking strings.

    Fails closed: if redaction itself breaks, the event is replaced by a placeholder.
    """
    try:
        out: EventDict = _redact((), dict(event_dict), 0, frozenset())
        return out
    except Exception:
        return {
            "event": "redaction_failed",
            "redaction_failed": True,
            "level": event_dict.get("level"),
        }


# ---- audit stream -----------------------------------------------------------------------------


def audit_event(event: str, *, category: str, outcome: str, **fields: object) -> str:
    """Emit one security audit event on the ``cem.audit`` logger and return its ``audit_event_id``.

    Never sampled and not subject to the configured ops level (the logger is pinned to INFO).
    Callers must not pass secrets (tokens, actor values).
    """
    audit_event_id = uuid.uuid4().hex
    audit_log.info(
        event,
        audit=True,
        audit_event_id=audit_event_id,
        category=category,
        outcome=outcome,
        **fields,
    )
    return audit_event_id


# ---- configuration ----------------------------------------------------------------------------


def configure_logging(
    level: str,
    json: bool,
    *,
    service: str,
    version: str,
    environment: str,
    instance: str | None = None,
    stream: IO[str] | None = None,
) -> None:
    """Configure structlog and the stdlib root logger. Idempotent.

    ``service`` is ``cem-api`` | ``cem-worker`` | ``cem-scheduler`` | ``cem-cli``; every event carries
    service, version, environment and instance (default ``hostname:pid``). ``stream`` defaults to
    stdout (the CLI passes stderr).
    """
    deploy = {
        "service": service,
        "version": version,
        "environment": environment,
        "instance": instance or f"{socket.gethostname()}:{os.getpid()}",
    }

    def add_deploy_context(_logger: object, _method: str, event_dict: EventDict) -> EventDict:
        for key, value in deploy.items():
            event_dict.setdefault(key, value)
        return event_dict

    shared: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        safe_exception_fields,
        add_deploy_context,
    ]
    renderer: Processor
    tail: list[Processor]
    if json:
        renderer = structlog.processors.JSONRenderer()
        tail = [structlog.processors.EventRenamer("message")]
    else:
        renderer = structlog.dev.ConsoleRenderer()
        tail = []

    structlog.configure(
        processors=[*shared, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        # Not cached: a re-configuration (tests, a second entry point) must reach module-level loggers.
        cache_logger_on_first_use=False,
    )
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            *tail,
            redact_processor,
            renderer,
        ],
    )
    handler = logging.StreamHandler(stream or sys.stdout)
    handler.setFormatter(formatter)

    # A broken handler must not print the raw (unredacted) record to stderr.
    logging.raiseExceptions = False

    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.WARNING)  # third parties: WARNING and up only
    logging.getLogger("cem").setLevel(level.upper())
    logging.getLogger("cem.audit").setLevel(logging.INFO)  # audit is not an ops-level concern

    # Route uvicorn through the same handler. Its access log carries the client address and the
    # raw query string, so it is switched off; the request_completed event replaces it.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        lg = logging.getLogger(name)
        lg.handlers.clear()
        lg.propagate = True
    logging.getLogger("uvicorn").setLevel(logging.INFO)
    logging.getLogger("uvicorn.error").setLevel(logging.INFO)
    logging.getLogger("uvicorn.access").disabled = True
    # httpx logs full request URLs at INFO; SQLAlchemy echo would print statements and parameters.
    for name in ("httpx", "httpcore", "sqlalchemy.engine", "psycopg", "asyncio"):
        logging.getLogger(name).setLevel(logging.WARNING)
