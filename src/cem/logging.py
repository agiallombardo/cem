"""structlog configuration: one-line JSON events, UTC timestamps, deploy context on every event.

Rules (logging best practices): constant message plus fields; never log payloads,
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
from datetime import UTC, date, datetime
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
    return {
        **_identity_fields(exc, chain, error_code),
        "frames": _frames(exc),
        "causes": _cause_fields(chain),
    }


def _identity_fields(
    exc: BaseException, chain: list[BaseException], error_code: str | None = None
) -> dict[str, str]:
    """The cheap fields (no traceback walk): types and the stable code."""
    return {
        "error_type": type(exc).__name__,
        "root_error_type": type(chain[-1]).__name__,
        "error_code": error_code or _derive_code(exc),
    }


def _cause_fields(chain: list[BaseException]) -> list[dict[str, object]]:
    causes = chain[1:]
    if len(causes) > MAX_CAUSES:
        causes = [*causes[: MAX_CAUSES - 1], causes[-1]]
    return [{"type": type(c).__name__, "frames": _frames(c)} for c in causes]


def _exception_of(value: object) -> BaseException | None:
    if value is True:
        return sys.exc_info()[1]
    if isinstance(value, BaseException):
        return value
    if isinstance(value, tuple) and len(value) == 3 and isinstance(value[1], BaseException):
        return value[1]
    return None


def safe_exception_fields(_logger: object, _method: str, event_dict: EventDict) -> EventDict:
    """Replace ``exc_info`` with :func:`error_fields` (type, code, frames, cause chain).

    Callers usually spread ``**error_fields(exc)`` next to ``exc_info=exc``; the traceback walks
    (``frames``, ``causes``) are only done for the fields still missing.
    """
    if "exc_info" not in event_dict:
        return event_dict
    exc = _exception_of(event_dict.pop("exc_info"))
    if exc is not None:
        chain = _chain(exc)
        for key, value in _identity_fields(exc, chain).items():
            event_dict.setdefault(key, value)
        if "frames" not in event_dict:
            event_dict["frames"] = _frames(exc)
        if "causes" not in event_dict:
            event_dict["causes"] = _cause_fields(chain)
    return event_dict


# ---- redaction backstop -----------------------------------------------------------------------
# Key matching ported from the logging best-practices redaction helper.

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

# Value patterns: our API key format ``name:scope:secret``, bearer tokens, JWTs. The key and JWT
# forms are guarded by a cheap literal test first; the JWT scan (:func:`_redact_jwts`) is a
# function, not a regex: ``eyJ[\w-]+\.[\w-]+\.[\w-]+`` measured quadratic at the length cap.
_API_KEY_VALUE = re.compile(r"[A-Za-z0-9._-]{1,64}:(?:read|operate):[^\s,]{8,}")
_BEARER_VALUE = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}")
_JWT_RUN = re.compile(r"[\w-]++(?:\.[\w-]++)*+")  # possessive: linear, no backtracking
_URL_VALUE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")
_NON_SPACE = re.compile(r"\S+")
_AUTHORITY_END = re.compile(r"[/?#@:]")


def _singular(seg: str) -> str:
    if seg.endswith("s") and seg[:-1] in _KNOWN:
        return seg[:-1]
    if seg in _KNOWN:  # ``status`` is a word of its own, not the plural of ``statu``
        return seg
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


_SCHEME_CHARS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+.-")


def _has_scheme(token: str, floor: int, at: int) -> bool:
    """Scheme characters end at ``at`` (a ``://``), not before ``floor``, and include a letter."""
    letter = False
    i = at
    while i > floor and token[i - 1] in _SCHEME_CHARS:
        i -= 1
        letter = letter or token[i].isalpha()
    return letter


def _strip_token_userinfo(token: str) -> str:
    """URL userinfo in one whitespace-free token, in a single left-to-right pass.

    After each ``://`` read up to the first of ``/ ? # @ :``. ``:`` means a ``user:password``
    shape: the password can hold ``#``, ``?``, ``/`` or ``@`` itself, so the authority cannot be
    delimited any earlier than the token's LAST ``@``, and everything up to it goes. ``@`` first
    means a user-only userinfo, which ends at that ``@`` (an ``@`` in a plain path, after ``/``,
    ``?`` or ``#``, is left alone). A ``host:port/a@b`` URL is over-redacted (fails closed). A
    scheme (``[A-Za-z][A-Za-z0-9+.-]*``, at least one letter, not reaching back into text already
    consumed) must precede the ``://``, exactly as the regex it replaced required: a bare ``://``
    must not eat a ``name:operate:`` prefix the API-key pattern still needs. The walk back over
    scheme characters stops at ``:`` or ``/``, so the stretches of two ``://`` are disjoint.
    The pointer only moves forward, so the cost is linear (the regex it replaced was quadratic).
    """
    last_at = token.rfind("@")
    out: list[str] = []
    pos = 0  # text before ``pos`` is already in ``out``
    scan = token.find("://")
    while scan != -1:
        start = scan + 3
        if not _has_scheme(token, pos, scan):
            scan = token.find("://", start)
            continue
        end = _AUTHORITY_END.search(token, start)
        if end is None:
            break
        delimiter = token[end.start()]
        if delimiter == ":" and last_at > end.start():
            out.append(token[pos:start])
            pos = last_at + 1
            break  # nothing after the last ``@`` can hold userinfo that is still unread
        if delimiter == "@":
            out.append(token[pos:start])
            pos = end.start() + 1
            scan = token.find("://", pos)
        else:
            scan = token.find("://", start)
    out.append(token[pos:])
    return "".join(out)


def _strip_userinfo(value: str) -> str:
    if "://" not in value or "@" not in value:
        return value
    return _NON_SPACE.sub(lambda m: _strip_token_userinfo(m.group()), value)


def _redact_run(match: re.Match[str]) -> str:
    """A run of ``.``-joined segments: ``eyJ`` + one more character, then two more segments."""
    segments = match.group().split(".")
    out: list[str] = []
    i = 0
    while i < len(segments):
        segment = segments[i]
        at = segment.find("eyJ")
        if at != -1 and at + 3 < len(segment) and i + 2 < len(segments):
            out.append(segment[:at] + REDACTED)
            i += 3
        else:
            out.append(segment)
            i += 1
    return ".".join(out)


def _redact_jwts(value: str) -> str:
    if "eyJ" not in value:
        return value
    return _JWT_RUN.sub(_redact_run, value)


def _scrub_string(value: str) -> str:
    if len(value) > MAX_STRING_LENGTH:
        value = value[:MAX_STRING_LENGTH] + TRUNCATED
    return _scrub_text(value)


def _scrub_text(value: str) -> str:
    """The pattern scrubs on an already length-capped string (split out so cost can be measured
    beyond the cap)."""
    # Userinfo first, before urlsplit: a password with '#', '?' or '/' would otherwise be split off
    # as path / query / fragment and survive.
    value = _strip_userinfo(value)
    if _URL_VALUE.match(value):  # a bare URL value: no query or fragment either
        try:
            parts = urlsplit(value)
            value = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
        except ValueError:
            return REDACTED
    if ":read:" in value or ":operate:" in value:
        value = _API_KEY_VALUE.sub(REDACTED, value)
    value = _BEARER_VALUE.sub(REDACTED, value)
    return _redact_jwts(value)


def _iso(value: date) -> str:
    """ISO 8601: an aware datetime in UTC with a trailing ``Z``, a naive one or a date as is.

    Aware means ``utcoffset()`` is not None. A tzinfo that raises (a third-party zone object) must
    not turn the whole event into ``redaction_failed``: that value alone becomes ``TRUNCATED``."""
    try:
        if isinstance(value, datetime) and value.utcoffset() is not None:
            try:
                utc = value.astimezone(UTC)
            except (OverflowError, ValueError):  # e.g. 9999-12-31T23:00-05:00 has no UTC form
                return value.isoformat()
            return utc.replace(tzinfo=None).isoformat() + "Z"
        return value.isoformat()
    except Exception:
        return TRUNCATED


def _redact(path: tuple[str, ...], value: Any, depth: int, seen: frozenset[int]) -> Any:
    if path and sensitive_key(path):
        return REDACTED
    if isinstance(value, str):
        return _scrub_string(value)
    if isinstance(value, datetime | date):  # JSONRenderer would repr() them
        return _iso(value)
    if isinstance(value, dict | list | tuple | set | frozenset):
        if depth >= MAX_REDACT_DEPTH or id(value) in seen:
            return TRUNCATED
        seen = seen | {id(value)}
        if isinstance(value, dict):
            return {str(k): _redact((*path, str(k)), v, depth + 1, seen) for k, v in value.items()}
        return [_redact(path, v, depth + 1, seen) for v in value]
    return value


_SAFE_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")
_FAILURE_SAFE = {
    "request_id": _SAFE_ID,
    "audit_event_id": _SAFE_ID,
    "timestamp": re.compile(r"[0-9T:.+Z-]{1,40}"),
}


def redact_processor(_logger: object, _method: str, event_dict: EventDict) -> EventDict:
    """Defense in depth: mask values of secret-looking keys and secret-looking strings.

    Fails closed: if redaction itself breaks, the event is replaced by a placeholder.
    """
    try:
        out: EventDict = _redact((), dict(event_dict), 0, frozenset())
        return out
    except Exception:
        line: EventDict = {
            "event": "redaction_failed",
            "redaction_failed": True,
            "level": event_dict.get("level"),
        }
        # Correlation survives so the line can still be tied to its request or audit event. This
        # path must not run the redaction code, so only a value of a strictly safe shape passes.
        for key, safe in _FAILURE_SAFE.items():
            value = event_dict.get(key)
            # "eyJ" is a JWT header: a client-chosen request id may be one
            if isinstance(value, str) and safe.fullmatch(value) and "eyJ" not in value:
                line[key] = value
        return line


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
    # urllib3 (under requests, used by dlt) logs query strings at DEBUG.
    quieted = ("httpx", "httpcore", "urllib3", "dlt", "sqlalchemy.engine", "psycopg", "asyncio")
    for name in quieted:
        logging.getLogger(name).setLevel(logging.WARNING)
