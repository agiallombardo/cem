"""Shared enumerations (Literal types) used by request filters AND response models.

They mirror the CHECK constraints in ``migrations/sql`` (0002, 0003); change both together.
"""

from __future__ import annotations

import re
from datetime import timedelta
from typing import Annotated, Literal

from pydantic import AfterValidator, Field, StringConstraints
from pydantic_core import PydanticCustomError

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
#: Longest start watermark accepted in a job request.
MAX_WATERMARK_LENGTH = 500

#: Furthest ahead a feed pause may reach (``until``): 3650 days, which is two or three days short of
#: 10 calendar years. Beyond it the stored instant can leave the range the database driver reads
#: back (year 9999 in UTC) and stall every scheduler pass.
MAX_PAUSE_SPAN = timedelta(days=3650)
MAX_PAUSE_DAYS = MAX_PAUSE_SPAN.days

#: Cc: C0/C1 controls including NUL (PostgreSQL text cannot hold NUL); Cs: lone surrogates (not
#: encodable as UTF-8). Either one reaching a query is a driver error, i.e. a 500.
CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]")


#: The rule as OpenAPI says it (the description of ``SafeText`` / ``SafeName`` / ``SafeWatermark``; a
#: field that sets its own description appends it).
CONTROL_CHARS_RULE = (
    "Must not contain control characters (NUL, C0/C1 controls, lone surrogates): "
    "422 control_characters."
)


def has_control_chars(value: str) -> bool:
    return CONTROL_CHARS.search(value) is not None


def no_control_chars(value: str) -> str:
    if has_control_chars(value):
        # A fixed type, so the 422 names the rule; the value is never quoted.
        raise PydanticCustomError("control_characters", "must not contain control characters")
    return value


#: A caller-supplied string (query, path or body) that is stored or compared in the database:
#: refuses control characters (NUL included). The 422 names the field and rule, never the value.
#: It has no length limit of its own: on an optional field (``SafeText | None``) a limit given with
#: ``Field`` runs AFTER the scan, so use ``SafeName`` / ``SafeWatermark`` there.
SafeText = Annotated[str, Field(description=CONTROL_CHARS_RULE), AfterValidator(no_control_chars)]


#: ``SafeText`` with the length limit inside the type: it runs before the scan, so a huge value is
#: refused by its length without being scanned (required or optional, unlike ``Field(max_length)``).
SafeName = Annotated[
    str,
    StringConstraints(max_length=MAX_NAME_LENGTH),
    Field(description=CONTROL_CHARS_RULE),
    AfterValidator(no_control_chars),
]
#: The same for a start watermark (at most ``MAX_WATERMARK_LENGTH`` characters).
SafeWatermark = Annotated[
    str,
    StringConstraints(max_length=MAX_WATERMARK_LENGTH),
    Field(description=CONTROL_CHARS_RULE),
    AfterValidator(no_control_chars),
]
