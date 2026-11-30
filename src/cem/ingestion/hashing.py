"""Stable payload hashing for change detection.

The hash is sha256 over canonical JSON: sorted keys, compact separators. The serialiser is strict:
it knows exactly these types and refuses everything else (a set, bytes or an arbitrary object would
otherwise be stringified into something unstable, such as an object address, and hash differently
on every run):

* ``str``, ``int``, ``bool``, ``None``, finite ``float``, ``list``/``tuple``, ``dict`` with ``str`` keys
  (the json module's native types; NaN and infinity are refused). A dict key that is not a ``str``
  is refused at any depth with ``TypeError`` (json would write ``1``, ``True`` or ``None`` as
  ``"1"``, ``"true"``, ``"null"``, so ``{1: x}`` and ``{"1": x}`` would hash the same). The check
  walks the payload once AFTER it serialised (a Python walk next to json's C encoder, so it is not
  free: measured on top of ``json.dumps``, about +17% for 60 flat str fields, +85% for 80 custom
  fields as ``{id, value}`` dicts, +170% for 200 nested objects, +30% for a list of 10k ints and
  +320% for 10k empty lists or 10k empty dicts and +290% for 3000 ``{"a": [i]}``
  dicts, the dict-dense worst case); a dict mixing key types is refused earlier by json's own sort, as a
  ``TypeError`` that names the types;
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
_STR_ONLY = frozenset({str})
#: Exact types that can hold no dict: a container whose children are all of these is not descended.
_LEAVES = frozenset({str, int, float, bool, type(None), datetime, date, Decimal, UUID})


def _refuse_non_str_keys(payload: object) -> None:
    """``TypeError`` for a dict key that is not a ``str``, anywhere in ``payload``.

    Called only AFTER ``json.dumps`` succeeded, so the payload is known to be acyclic, not too
    deep and made of supported types: no visited set is needed and an iterative walk is safe. The
    C-level ``issuperset(map(type, ...))`` tests settle all-``str`` keys and all-leaf children
    without a Python loop (a ``str`` subclass key falls through to the ``isinstance`` loop).
    """
    if not isinstance(payload, _CONTAINERS):
        return
    stack: list[Any] = [payload]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            if not _STR_ONLY.issuperset(map(type, node)):
                _check_keys(node)
            children: Any = node.values()
        else:
            children = node
        if _LEAVES.issuperset(map(type, children)):
            continue
        for child in children:
            kind = type(child)
            if kind in _LEAVES:
                continue
            if kind is dict:  # the common case in a list of records: keys here, values later
                if not child:
                    continue
                if not _STR_ONLY.issuperset(map(type, child)):
                    _check_keys(child)
                if not _LEAVES.issuperset(map(type, child.values())):
                    stack.append(child)
            elif kind is list or kind is tuple:
                if child:
                    stack.append(child)
            elif isinstance(child, _CONTAINERS):
                stack.append(child)


def _check_keys(node: dict[Any, Any]) -> None:
    """The slow path of the key test: a ``str`` subclass is fine, anything else is refused."""
    for key in node:
        if not isinstance(key, str):
            raise TypeError(f"unsupported type in payload: dict key {type(key).__name__}")


def canonical_json(payload: dict[str, Any]) -> str:
    try:
        text = json.dumps(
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
    # json has accepted the payload; json writes a non-str key (1, True, None, 1.5) as a string, so
    # it must be refused here. (Mixed key types in one dict are refused by json itself, in its
    # sort, as a TypeError naming the types.)
    _refuse_non_str_keys(payload)
    return text


def hash_json(payload_json: str) -> bytes:
    """Hash of an already-built canonical JSON string (build it once, hash it from the text)."""
    return hashlib.sha256(payload_json.encode("utf-8")).digest()


def payload_hash(payload: dict[str, Any]) -> bytes:
    return hash_json(canonical_json(payload))
