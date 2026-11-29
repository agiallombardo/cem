"""The audit actor: ``<app>/<person>`` (API), ``cli/<person>`` (CLI), ``scheduler``.

One rule for every entry point (API header, CLI ``--actor``): the whole actor is stored in
``landing.ingest_job_control.actor`` (CHECK: at most 200 characters) and in ``requested_by``, so the
PERSON part may use ``200 - len(app) - 1`` characters. A longer value is refused, never clipped: a
clipped actor would name somebody else in the audit trail.
"""

from __future__ import annotations

import unicodedata

MAX_ACTOR_LENGTH = 200
#: Unicode categories refused in an actor: controls (C0, DEL, C1), format characters (bidi
#: overrides, zero-width), surrogates and line/paragraph separators. Audit logs must stay readable.
_FORBIDDEN_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})
#: Private-use (Co) and unassigned (Cn) code points: they render as nothing or as a look-alike.
_UNPRINTABLE_CATEGORIES = frozenset({"Co", "Cn"})
#: Characters outside the categories above that still render blank: Hangul fillers and the Braille
#: blank. A name made of them looks empty or like somebody else.
_INVISIBLE = frozenset({"\u115f", "\u1160", "\u3164", "\uffa0", "\u2800"})


def max_person_length(app: str | None) -> int:
    """Longest person name that keeps ``<app>/<person>`` within the 200-character actor limit."""
    return MAX_ACTOR_LENGTH - len(app) - 1 if app else MAX_ACTOR_LENGTH


def person_problem(person: str, app: str | None = None) -> str | None:
    """Why ``person`` cannot be an actor name (never the value itself), or None when it is fine.
    ``person`` is already stripped."""
    if not person:
        return "is empty"
    limit = max_person_length(app)
    if len(person) > limit:
        return f"is longer than {limit} characters"
    if any(unicodedata.category(ch) in _FORBIDDEN_CATEGORIES for ch in person):
        return "has control characters"
    if any(unicodedata.category(ch) in _UNPRINTABLE_CATEGORIES for ch in person):
        return "has private-use or unassigned characters"
    if any(ch in _INVISIBLE for ch in person):
        return "has invisible filler characters"
    if unicodedata.normalize("NFC", person) != person:
        # Refused, not normalised: two spellings of one name would be two different actors.
        return "is not NFC-normalised"
    return None
