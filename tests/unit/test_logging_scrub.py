"""The value scrubs are linear and equal to the regexes they replaced (differential fuzz).

The old patterns were measured quadratic at the 4096-character cap (7-9 ms for URL userinfo,
5 ms for JWTs); they are copied here as the oracle for what must still be removed.
"""

from __future__ import annotations

import random
import re
import time

import pytest

from cem.logging import REDACTED, _redact_jwts, _scrub_text, _strip_userinfo

_OLD_USERINFO = re.compile(r"(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*://)(?:[^\s/?#@:]*:\S*|[^\s/?#@]*)@")
_OLD_JWT = re.compile(r"eyJ[\w-]+\.[\w-]+\.[\w-]+")
_OLD_KEY = re.compile(r"[A-Za-z0-9._-]{1,64}:(?:read|operate):[^\s,]{8,}")
_OLD_BEARER = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}")
_CHAIN_FRAGMENTS = [
    "a", "x:read:", ":operate:", "Bearer ", "12345678", "eyJab.cd.ef", "://", ":", "@", "/", " ",
    "svc", ".", "-", "eyJ",
]  # fmt: skip
_JWT_FRAGMENTS = ["eyJ", "eyJ", ".", ".", "a", "-", "b", "_", "x", " "]
_FRAGMENTS = ["a", "b", "1", "eyJ", ".", "://", ":", "@", "/", "?", "#", " ", "-", "_"]


def _old_userinfo(value: str) -> str:
    return _OLD_USERINFO.sub(r"\g<scheme>", value)


def _old_values(value: str) -> str:
    for pattern in (_OLD_KEY, _OLD_BEARER, _OLD_JWT):
        value = pattern.sub(REDACTED, value)
    return value


def _fuzz_strings(
    count: int = 4000, seed: int = 20260730, fragments: list[str] = _FRAGMENTS
) -> list[str]:
    rng = random.Random(seed)  # noqa: S311 - seeded fuzz, not cryptography
    return ["".join(rng.choices(fragments, k=rng.randint(0, 14))) for _ in range(count)]


def test_userinfo_equals_the_old_pattern_on_every_input() -> None:
    changed = 0
    for value in _fuzz_strings() + _fuzz_strings(6000, seed=5, fragments=_CHAIN_FRAGMENTS):
        old = _old_userinfo(value)
        assert _strip_userinfo(value) == old, value
        changed += old != value
    assert changed > 100  # the fuzz really strips userinfo

    for value in (
        "://u:pw@h",  # no scheme: the old pattern leaves it, so must the new one
        "://svc:operate:aaaa@longsecrettail",
        "a://x@://y:z@",  # the second '://' has no scheme chars of its own left to use
        "9://u@h",  # a scheme needs a letter
        "a1+.-://u:p@h",
    ):
        assert _strip_userinfo(value) == _old_userinfo(value), value


def test_a_scheme_less_separator_does_not_eat_the_api_key_prefix() -> None:
    # the userinfo scrub must not remove "svc:operate:" before the key pattern can see it
    assert _scrub_text("://svc:operate:aaaa@longsecrettail") == f"://{REDACTED}"


def test_jwt_redaction_is_the_same_language_as_the_old_pattern() -> None:
    hits = 0
    for value in _fuzz_strings(6000, seed=7, fragments=_JWT_FRAGMENTS):
        assert _redact_jwts(value) == _OLD_JWT.sub(REDACTED, value), value
        hits += REDACTED in _redact_jwts(value)
    assert hits > 50


def test_scrub_text_equals_the_old_chain_on_every_input_and_every_pattern_fires() -> None:
    fires = {"key": 0, "bearer": 0, "jwt": 0}
    for value in _fuzz_strings(8000, seed=99, fragments=_CHAIN_FRAGMENTS):
        assert _scrub_text(value) == _old_values(_pre_url(value)), value
        before = _pre_url(value)
        fires["key"] += _OLD_KEY.sub(REDACTED, before) != before
        fires["bearer"] += _OLD_BEARER.sub(REDACTED, before) != before
        fires["jwt"] += _OLD_JWT.sub(REDACTED, before) != before
    assert all(n > 100 for n in fires.values()), fires  # not vacuous for any value pattern


def _pre_url(value: str) -> str:
    """The old chain up to the value patterns (urlsplit step included)."""
    from urllib.parse import urlsplit, urlunsplit

    value = _old_userinfo(value)
    if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*://", value):
        try:
            parts = urlsplit(value)
            value = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
        except ValueError:
            return REDACTED
    return value


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("xeyJabc.def.ghi!", f"x{REDACTED}!"),
        ("eyJ.a.b", "eyJ.a.b"),  # nothing after eyJ in its segment
        ("eyJa.b", "eyJa.b"),  # only two segments
        ("eyJa.b.c.eyJd.e.f", f"{REDACTED}.{REDACTED}"),
        ("eyJa.b.c.d", f"{REDACTED}.d"),
        ("eyJa..b.c", "eyJa..b.c"),  # an empty segment ends the run
        ("a.eyJb.c.d.e", f"a.{REDACTED}.e"),
        ("x:read:12345678 and eyJa.b.c", f"{REDACTED} and {REDACTED}"),
    ],
)
def test_jwt_examples(raw: str, expected: str) -> None:
    assert _scrub_text(raw) == expected


# ---- growth ------------------------------------------------------------------------------------

_BIG = 200_000
_BOUND_SECONDS = 2.0  # linear is tens of milliseconds here; the quadratic patterns need 10+ s


@pytest.mark.parametrize(
    "value",
    [
        "a" * _BIG,
        "a://:" * (_BIG // 5),
        "a://" * (_BIG // 4),
        "a://x:" * (_BIG // 6) + "@",
        "eyJ" * (_BIG // 3),
        "eyJ." * (_BIG // 4),
        "a@" * (_BIG // 2),
        "eyJa.b" * (_BIG // 6),
    ],
    ids=["a", "a://:", "a://", "a://x:@", "eyJ", "eyJ.", "a@", "eyJa.b"],
)
def test_scrubbing_is_linear_beyond_the_length_cap(value: str) -> None:
    start = time.perf_counter()
    _scrub_text(value)
    elapsed = time.perf_counter() - start
    assert elapsed < _BOUND_SECONDS, f"{elapsed:.2f}s for {len(value)} characters"
