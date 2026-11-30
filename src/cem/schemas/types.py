"""Shared enumerations (Literal types) used by request filters AND response models.

They mirror the CHECK constraints in ``migrations/sql`` (0002, 0003); change both together.
"""

from __future__ import annotations

import unicodedata
from datetime import timedelta
from typing import Annotated, Literal

from pydantic import AfterValidator

JobKind = Literal["scheduled", "manual", "backfill", "shadow", "parity"]
#: Kinds a caller may ask for (``scheduled`` jobs are created only by the scheduler).
RequestableJobKind = Literal["manual", "backfill", "shadow", "parity"]
JobStatus = Literal["queued", "running", "paused", "succeeded", "failed", "cancelled"]
ControlRequest = Literal["pause", "cancel"]
#: ``merge`` (migration 0006, round 5): a start request coalesced into a queued job and changed it.
ControlAction = Literal["pause", "resume", "cancel", "merge"]
ControlOutcome = Literal["applied", "requested", "honoured", "noop", "refused", "dropped"]
CompareMode = Literal["payload_hash", "projection_hash"]
ParityStatus = Literal["running", "completed", "failed"]
DiffKind = Literal["missing_left", "missing_right", "hash_differs"]
FeedHealth = Literal[
    "retired", "paused", "stuck", "never_loaded", "late", "failing", "degraded", "healthy"
]
#: ``stopped`` (migration 0003): a run segment ended by pause or cancel; neither success nor failure.
BatchStatus = Literal["running", "succeeded", "failed", "stopped"]

#: Longest source system code / entity accepted in a path or query string.
MAX_NAME_LENGTH = 100

#: Furthest ahead a feed pause may reach (``until``): beyond it the stored instant can leave the
#: range the database driver reads back (year 9999 in UTC) and stall every scheduler pass.
MAX_PAUSE_SPAN = timedelta(days=3650)


def _no_control_chars(value: str) -> str:
    # Cc: C0/C1 controls including NUL (PostgreSQL text cannot hold NUL); Cs: lone surrogates (not
    # encodable as UTF-8). Either one reaching a query is a driver error, i.e. a 500.
    if any(unicodedata.category(ch) in ("Cc", "Cs") for ch in value):
        raise ValueError("must not contain control characters")  # the value is never quoted
    return value


#: A caller-supplied string (query, path or body) that is stored or compared in the database:
#: refuses control characters (NUL included). The 422 names the field and rule, never the value.
SafeText = Annotated[str, AfterValidator(_no_control_chars)]
