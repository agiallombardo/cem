"""Opaque keyset cursors: base64url(JSON). A cursor is a position, never a security token."""

from __future__ import annotations

import base64
import binascii
import json
import re
from datetime import datetime
from typing import Any

MAX_CURSOR_LENGTH = 512
_MAX_ID = 2**63 - 1  # a bigint
#: What ``encode_cursor`` emits: the URL-safe alphabet, no padding. Anything else was not issued.
_CURSOR_ALPHABET = re.compile(r"[A-Za-z0-9_-]+")


class InvalidCursorError(ValueError):
    """The cursor is not one this API issued (malformed, wrong shape or wrong list)."""


def encode_cursor(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode(cursor: str) -> dict[str, Any]:
    if not cursor or len(cursor) > MAX_CURSOR_LENGTH:
        raise InvalidCursorError("cursor is empty or too long")
    if not _CURSOR_ALPHABET.fullmatch(cursor):
        raise InvalidCursorError("cursor is not valid")
    try:
        # validate=True: a stray character is an error, never silently dropped.
        raw = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
        payload = json.loads(raw)
    except (binascii.Error, ValueError) as exc:  # UnicodeDecodeError is a ValueError
        raise InvalidCursorError("cursor is not valid") from exc
    if not isinstance(payload, dict):
        raise InvalidCursorError("cursor is not valid")
    return payload


def _is_id(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= _MAX_ID


def encode_job_cursor(created_at: datetime, job_id: int) -> str:
    return encode_cursor({"t": created_at.isoformat(), "i": job_id})


def decode_job_cursor(cursor: str) -> tuple[datetime, int]:
    """Position of the last job on the previous page: ``(created_at, job_id)``."""
    p = _decode(cursor)
    if p.keys() != {"t", "i"}:
        raise InvalidCursorError("cursor is not valid")
    try:
        t, i = p["t"], p["i"]
        if not isinstance(t, str) or not _is_id(i):
            raise InvalidCursorError("cursor is not valid")
        created_at = datetime.fromisoformat(t)
    except (KeyError, ValueError) as exc:
        raise InvalidCursorError("cursor is not valid") from exc
    if created_at.utcoffset() is None:
        raise InvalidCursorError("cursor is not valid")
    return created_at, int(i)


def encode_diff_cursor(diff_kind: str, parity_diff_id: int) -> str:
    return encode_cursor({"k": diff_kind, "i": parity_diff_id})


def decode_diff_cursor(cursor: str) -> tuple[str, int]:
    """Position of the last diff on the previous page: ``(diff_kind, parity_diff_id)``."""
    p = _decode(cursor)
    if p.keys() != {"k", "i"}:
        raise InvalidCursorError("cursor is not valid")
    k, i = p.get("k"), p.get("i")
    if k not in ("missing_left", "missing_right", "hash_differs"):
        raise InvalidCursorError("cursor is not valid")
    if not _is_id(i):
        raise InvalidCursorError("cursor is not valid")
    assert isinstance(i, int)  # noqa: S101 - narrowed by _is_id
    return str(k), i


def encode_control_cursor(control_id: int) -> str:
    return encode_cursor({"i": control_id})


def decode_control_cursor(cursor: str) -> int:
    """Position of the last control entry on the previous page: its ``control_id``."""
    p = _decode(cursor)
    if p.keys() != {"i"}:
        raise InvalidCursorError("cursor is not valid")
    i = p.get("i")
    if not _is_id(i):
        raise InvalidCursorError("cursor is not valid")
    assert isinstance(i, int)  # noqa: S101 - narrowed by _is_id
    return i


def encode_ticket_cursor(opened_at: datetime, ticket_id: int) -> str:
    return encode_cursor({"o": opened_at.isoformat(), "i": ticket_id})


def decode_ticket_cursor(cursor: str) -> tuple[datetime, int]:
    """Position of the last ticket on the previous page: ``(opened_at, ticket_id)``."""
    p = _decode(cursor)
    if p.keys() != {"o", "i"}:
        raise InvalidCursorError("cursor is not valid")
    o, i = p["o"], p["i"]
    if not isinstance(o, str) or not _is_id(i):
        raise InvalidCursorError("cursor is not valid")
    try:
        opened_at = datetime.fromisoformat(o)
    except ValueError as exc:
        raise InvalidCursorError("cursor is not valid") from exc
    if opened_at.utcoffset() is None:
        raise InvalidCursorError("cursor is not valid")
    return opened_at, int(i)


def encode_customer_cursor(customer_id: int) -> str:
    return encode_cursor({"c": customer_id})


def decode_customer_cursor(cursor: str) -> int:
    """Position of the last customer on the previous page: its ``customer_id``."""
    p = _decode(cursor)
    if p.keys() != {"c"}:
        raise InvalidCursorError("cursor is not valid")
    c = p["c"]
    if not _is_id(c):
        raise InvalidCursorError("cursor is not valid")
    assert isinstance(c, int)  # noqa: S101 - narrowed by _is_id
    return c
