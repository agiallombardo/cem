"""Extractor-side record helpers: allow-list stripping and normalisation.

No error raised or stored here quotes a source value.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from cem.ingestion.extract.feeds import REJECT_COLUMN, FeedConfig
from cem.ingestion.store import is_utf8_encodable

REJECT_REASON = (
    "row could not be normalised (invalid id, timestamp, date, boolean, number or nested value)"
)
MISSING_KEY_REASON = "row has no source key"

_CHECKSUM_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"


def _checksum(s15: str) -> str:
    out = ""
    for i in range(0, 15, 5):
        bits = sum(1 << j for j, c in enumerate(s15[i : i + 5]) if "A" <= c <= "Z")
        out += _CHECKSUM_ALPHABET[bits]
    return out


def sf_id_15_to_18(s: str) -> str:
    """Canonical 18-char Salesforce ID from a 15- or 18-char ID.

    18-char input is canonicalized, not passed through: the 3-char suffix
    encodes the case of the first 15 chars, so a case-mangled ID (e.g. a
    lower-cased export) is rebuilt from the suffix. A suffix outside the
    checksum alphabet, or one demanding upper case on a digit, is invalid.
    Only a canonical body or an all-lower-case body is accepted; any other
    body that contradicts its suffix raises ValueError.
    """
    if len(s) not in (15, 18):
        raise ValueError(f"Salesforce ID must be 15 or 18 chars, got {len(s)}")
    if not (s.isascii() and s.isalnum()):
        raise ValueError("Salesforce ID must be ASCII alphanumeric")
    if len(s) == 15:
        return s + _checksum(s)
    body, suffix = s[:15], s[15:].upper()  # suffix alphabet is upper-case
    chars: list[str] = []
    for chunk in range(3):
        if suffix[chunk] not in _CHECKSUM_ALPHABET:
            raise ValueError("invalid Salesforce ID checksum suffix")
        bits = _CHECKSUM_ALPHABET.index(suffix[chunk])
        for j, c in enumerate(body[chunk * 5 : chunk * 5 + 5]):
            upper = bool(bits >> j & 1)
            if upper and not c.isalpha():
                raise ValueError("inconsistent Salesforce ID checksum suffix")
            chars.append(c.upper() if upper else c.lower())
    canonical = "".join(chars)
    letters = [c for c in body if c.isalpha()]
    # Accept the input body only if it is already canonical, or a lower-cased
    # export (all letters lower-case) that matches canonical ignoring case. An
    # all-upper or mixed body that contradicts the suffix is a different real
    # ID, so it is rejected rather than re-cased onto another record.
    lower_export = (
        bool(letters) and all(c.islower() for c in letters) and body.lower() == canonical.lower()
    )
    if body != canonical and not lower_export:
        raise ValueError("Salesforce ID case contradicts its checksum suffix")
    return canonical + suffix


def to_utc(value: str, zone: str) -> str:
    """Convert an ISO-8601 timestamp to UTC ISO-8601.

    Offset-aware input (incl. trailing 'Z') is converted directly and `zone`
    is ignored. Naive input is read as local time in IANA `zone`.

    DST edge cases use fold=0 deterministically: an ambiguous local time
    (clocks fall back, occurs twice) resolves to its first occurrence (the
    pre-transition offset); a nonexistent local time (clocks spring forward)
    is read with the pre-transition offset, so it lands one hour later in UTC
    than the wall-clock gap suggests. No exception is raised for either.
    """
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ZoneInfo(zone), fold=0)
        return dt.astimezone(UTC).isoformat()
    except (ValueError, OverflowError):
        raise ValueError("not a usable ISO-8601 timestamp") from None


def _check_type(name: str, value: object, cfg: FeedConfig) -> None:
    """A boolean, number or date field must hold one: anything else (a field setting pointing at
    text) rejects its row, and cannot reach the typed staging column or put text in a date."""
    kind = cfg.column_types.get(name)
    ok = True
    if kind == "bool":
        ok = isinstance(value, bool)
    elif kind == "double":
        ok = isinstance(value, int | float) and not isinstance(value, bool)
    elif name in cfg.date_fields:
        ok = isinstance(value, str) and date.fromisoformat(value).isoformat() == value
    if not ok:
        raise ValueError(f"field {name!r} does not hold its type")


def strip(record: Mapping[str, Any], cfg: FeedConfig) -> dict[str, Any]:
    """Keep only allow-listed fields; apply ID and local-time conversions.

    Allow-listed values must be scalars; nested dict/list raises ValueError
    (naming the field, never the value) so sub-fields cannot leak.
    """
    out = {k: record[k] for k in cfg.allow if k in record}
    for k, v in out.items():
        if isinstance(v, dict | list | tuple):
            raise ValueError(f"allow-listed field {k!r} holds a nested value; flatten before strip")
    for k in cfg.sf_id_fields:
        if out.get(k) is not None:
            out[k] = sf_id_15_to_18(out[k])
    for k, v in out.items():
        if v is not None:
            _check_type(k, v, cfg)
    for k, zone in cfg.local_time_fields.items():
        if out.get(k) is not None:
            out[k] = to_utc(out[k], zone)
    return out


def _storable(value: object) -> bool:
    """False for a string a destination cannot hold: NUL, or not UTF-8 encodable."""
    return not isinstance(value, str) or ("\x00" not in value and is_utf8_encodable(value))


def _valid_key(record: Mapping[str, Any], cfg: FeedConfig) -> str | None:
    """The normalised key of a rejected row, or None when the key itself is unusable."""
    try:
        only_key = {cfg.key_field: record.get(cfg.key_field)}
        key = strip(only_key, cfg)[cfg.key_field]
    except Exception:
        return None
    return key if isinstance(key, str) and key.strip() and _storable(key) else None


def to_row(record: Mapping[str, Any], cfg: FeedConfig) -> dict[str, Any]:
    """The staged row for one source record: stripped, or a reject row that carries no value
    besides a valid key. Never raises for a bad value, so one row cannot fail an extract."""
    try:
        row = strip(record, cfg)
        if not all(map(_storable, row.values())):  # one such value would fail the whole load
            raise ValueError("unstorable string")
    except Exception:  # any failure rejects the row; its message is never stored
        return {cfg.key_field: _valid_key(record, cfg), REJECT_COLUMN: REJECT_REASON}
    if row.get(cfg.key_field) is None:
        return {cfg.key_field: None, REJECT_COLUMN: MISSING_KEY_REASON}
    return row
