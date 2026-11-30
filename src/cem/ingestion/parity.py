"""Parity: compare two sides (key -> hash) and list the differences.

Key-map registry plus :func:`diff_sides`, the pure in-memory reference implementation (unit-tested
and used as the oracle for the SQL path). Production comparison runs in PostgreSQL, in
``cem.ingestion.parity_store``, so no side is ever held in Python memory.

Sides: a feed's CURRENT landing state (``source_record_current``, payload hashes only) or the
SHADOW record of a job (payload and optional projection hashes). A hash of the raw payload is only
meaningful between two sides of the SAME payload shape (shadow vs current of one feed). Comparing
two different systems (legacy vs new) needs ``compare_mode='projection_hash'``: both sides must be
shadow runs whose loaders declare ``parity_projection`` and hash it the same way, and usually a
registered key map because the systems' keys differ.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

KeyMap = Callable[[str], str | None]

_KEY_MAPS: dict[str, KeyMap] = {}


def register_key_map(name: str) -> Callable[[KeyMap], KeyMap]:
    """Decorator: register a left-key -> right-key function (None = no counterpart)."""

    def deco(fn: KeyMap) -> KeyMap:
        if name in _KEY_MAPS:
            raise ValueError(f"key map {name!r} already registered")
        _KEY_MAPS[name] = fn
        return fn

    return deco


def get_key_map(name: str) -> KeyMap:
    try:
        return _KEY_MAPS[name]
    except KeyError:
        raise KeyError(f"no key map registered as {name!r}") from None


@dataclass(frozen=True, slots=True)
class Diff:
    kind: str  # missing_left | missing_right | hash_differs
    left_key: str | None
    right_key: str | None
    left_hash: bytes | None
    right_hash: bytes | None


@dataclass(slots=True)
class ParityResult:
    matched: int = 0
    missing_left: int = 0  # present on the right only
    missing_right: int = 0  # present on the left only
    differing: int = 0
    diffs: list[Diff] = field(default_factory=list)


def diff_sides(
    left: Mapping[str, bytes], right: Mapping[str, bytes], key_map: KeyMap | None = None
) -> ParityResult:
    """Compare ``left`` and ``right`` (key -> hash). ``key_map`` translates left keys to right keys.

    A left key the map sends to None, or to a key absent on the right, is ``missing_right``.
    Two left keys mapping to one right key is a broken map and raises ``ValueError`` whether or not
    that right key exists on the right: the SQL path stores every mapped key under a unique index,
    so it refuses the collision either way and this oracle must agree.
    """
    result = ParityResult()
    seen_right: dict[str, str] = {}
    for lkey in sorted(left):
        rkey = key_map(lkey) if key_map is not None else lkey
        if rkey is not None:
            if rkey in seen_right:
                raise ValueError(
                    f"key map is not one-to-one: {seen_right[rkey]!r} and {lkey!r} -> {rkey!r}"
                )
            seen_right[rkey] = lkey
        if rkey is None or rkey not in right:
            result.missing_right += 1
            result.diffs.append(Diff("missing_right", lkey, None, left[lkey], None))
            continue
        if left[lkey] == right[rkey]:
            result.matched += 1
        else:
            result.differing += 1
            result.diffs.append(Diff("hash_differs", lkey, rkey, left[lkey], right[rkey]))
    for rkey in sorted(set(right) - set(seen_right)):
        result.missing_left += 1
        result.diffs.append(Diff("missing_left", None, rkey, None, right[rkey]))
    return result
