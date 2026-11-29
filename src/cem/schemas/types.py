"""Shared enumerations (Literal types) used by request filters AND response models.

They mirror the CHECK constraints in ``migrations/sql`` (0002, 0003); change both together.
"""

from __future__ import annotations

from typing import Literal

JobKind = Literal["scheduled", "manual", "backfill", "shadow", "parity"]
#: Kinds a caller may ask for (``scheduled`` jobs are created only by the scheduler).
RequestableJobKind = Literal["manual", "backfill", "shadow", "parity"]
JobStatus = Literal["queued", "running", "paused", "succeeded", "failed", "cancelled"]
ControlRequest = Literal["pause", "cancel"]
ControlAction = Literal["pause", "resume", "cancel"]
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
