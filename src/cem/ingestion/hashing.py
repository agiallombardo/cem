"""Stable payload hashing for change detection.

The hash is sha256 over canonical JSON: sorted keys, compact separators. The serialiser is strict:
it knows exactly these types and refuses everything else (a set, bytes or an arbitrary object would
otherwise be stringified into something unstable, such as an object address, and hash differently
on every run):

* ``str``, ``int``, ``bool``, ``None``, finite ``float``, ``list``/``tuple``, ``dict`` with ``str`` keys
  (the json module's native types; NaN and infinity are refused). A dict key that is not a ``str``
  is refused at any depth (json would write ``1``, ``True`` or ``None`` as ``"1"``, ``"true"``,
  ``"null"``, so ``{1: x}`` and ``{"1": x}`` would hash the same);
* ``datetime``: aware only, written as UTC ISO 8601 (the same instant in two zones hashes the same).
  A naive datetime is refused: the database cannot tell a wrong instant from a right one, so
  loaders must convert first;
* ``date``: ISO 8601 date;
* ``Decimal``: a JSON STRING in plain positional notation with trailing zeros stripped and no
  exponent (``Decimal("1.50")`` and ``Decimal("1.5")`` hash the same, ``-0`` is ``"0"``). The text
  is exact and context-free: every digit is kept (no rounding to the ambient decimal context, so
  two values that differ at the 30th digit hash differently whatever ``decimal.getcontext()``
  says). NaN, infinity and a non-zero value whose adjusted exponent is beyond
  ``+/-MAX_DECIMAL_EXPONENT`` (1000), or one written with more than 1000 fractional digits
  (trailing zeros count: the check is on the exponent as given), are refused, so the text stays
  under about 2000 characters (up to 1001 integer and 1000 fractional digits). A Decimal never
  equals the same number sent as an int or float (``"1"`` is not ``1``): pick one representation
  per field in the loader;
* ``UUID``: the lowercase hyphenated string.

Refusals raise ``TypeError`` (unknown type) or ``ValueError`` (bad value, including an arithmetic
overflow such as a datetime at year 9999 whose UTC form is out of range); the runner rejects the
row. Error messages name the type, never the value.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

#: Largest ``abs(Decimal.adjusted())`` accepted, and the most fractional digits (the exponent may
#: not be below its negative): bounds the plain-notation text to about 2000 characters
#: (``1E+1000000`` would otherwise render a million digits).
MAX_DECIMAL_EXPONENT = 1000


class NaiveDatetimeError(ValueError):
    """A datetime without a UTC offset reached the loader contract."""


def _decimal_text(value: Decimal) -> str:
    if not value.is_finite():
        raise ValueError("non-finite Decimal in payload")
    if value == 0:
        return "0"  # also folds -0 and 0.000
    exponent = int(value.as_tuple().exponent)  # finite here, so an int
    if abs(value.adjusted()) > MAX_DECIMAL_EXPONENT or exponent < -MAX_DECIMAL_EXPONENT:
        raise ValueError("Decimal exponent out of range in payload")
    # format(..., "f") is exact (no context rounding, unlike normalize()); trailing zeros are
    # stripped only after a decimal point so "100" stays "100".
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _default(value: object) -> str:
    if isinstance(value, datetime):  # check first: datetime is a subclass of date
        if value.tzinfo is None or value.utcoffset() is None:
            raise NaiveDatetimeError("naive datetime in payload; convert to UTC at the loader")
        return value.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return _decimal_text(value)
    if isinstance(value, UUID):
        return str(value)
    raise TypeError(f"unsupported type in payload: {type(value).__name__}")


_CONTAINERS = (dict, list, tuple)
_EXACT_CONTAINERS = frozenset(_CONTAINERS)


def _refuse_non_str_keys(payload: object) -> None:
    """``TypeError`` for a dict key that is not a ``str``, anywhere in ``payload``.

    Iterative (a payload nested 200k deep must reach json's own "too deep" error, not blow the
    stack here) and cycle-safe (each container is visited once; json then reports the cycle).
    Only dict/list/tuple children are pushed, and the all-``str`` test of a dict's keys runs in C
    (``set(map(type, node))``), so the walk costs little next to the serialisation itself.
    """
    stack: list[Any] = [payload]
    seen = {id(payload)}
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            if not set(map(type, node)) <= {str}:  # a str subclass falls through to the loop
                for key in node:
                    if not isinstance(key, str):
                        raise TypeError(
                            f"unsupported type in payload: dict key {type(key).__name__}"
                        )
            children: Any = node.values()
        else:
            children = node
        for child in children:
            is_container = type(child) in _EXACT_CONTAINERS or isinstance(child, _CONTAINERS)
            if is_container and id(child) not in seen:
                seen.add(id(child))
                stack.append(child)


def canonical_json(payload: dict[str, Any]) -> str:
    _refuse_non_str_keys(payload)
    try:
        return json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            default=_default,
            allow_nan=False,
        )
    except RecursionError:
        raise ValueError("payload is nested too deeply") from None
    except ArithmeticError:  # decimal.Overflow, OverflowError (datetime beyond year 9999 in UTC)
        raise ValueError("value out of range in payload") from None


def hash_json(payload_json: str) -> bytes:
    """Hash of an already-built canonical JSON string (build it once, hash it from the text)."""
    return hashlib.sha256(payload_json.encode("utf-8")).digest()


def payload_hash(payload: dict[str, Any]) -> bytes:
    return hash_json(canonical_json(payload))
