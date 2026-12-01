from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator
from pydantic_core import PydanticCustomError

from cem.schemas.types import (
    CONTROL_CHARS_RULE,
    MAX_PAUSE_DAYS,
    MAX_PAUSE_SPAN,
    CompareMode,
    ControlAction,
    ControlOutcome,
    ControlRequest,
    DiffKind,
    JobKind,
    JobStatus,
    ParityStatus,
    RequestableJobKind,
    SafeName,
    SafeText,
    SafeWatermark,
)


class FullCompareOut(BaseModel):
    """Progress of a full_compare run: read the whole source, then mark missing keys deleted."""

    phase: Literal["paging", "sweep", "done"] = Field(
        description="paging: reading the source; sweep: marking missing keys deleted; done."
    )
    seen_count: int = Field(description="Distinct source keys recorded so far in this pass.")
    live_count: int | None = Field(
        None,
        description="Live records of the feed: a running total while the source is being read "
        "(it can still change), final when the sweep begins; null before the first count.",
    )
    candidate_count: int | None = Field(
        None,
        description="Of those, the records not seen so far (what the sweep would mark): a running "
        "total while counting, final when the sweep begins; null before the first count.",
    )
    deleted_count: int = Field(description="Records marked deleted so far.")
    restarts: int = Field(
        description="Times the pass restarted from page one because its seen keys were lost."
    )


class JobOut(BaseModel):
    job_id: int
    kind: JobKind
    source_system: str
    entity: str
    status: JobStatus
    control_request: ControlRequest | None = Field(
        None, description="A pause or cancel asked of a running job, honoured between pages."
    )
    priority: int
    requested_by: str | None = Field(
        None,
        description="Audit actor, 'app/person' (or 'scheduler'). Null for read-scope keys: the "
        "people who acted are shown to operate-scope callers only.",
    )
    start_watermark: str | None = None
    window_from: datetime | None = None
    window_to: datetime | None = None
    not_before: datetime
    attempts: int
    max_attempts: int
    last_error: str | None = None
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    shadow_purged_at: datetime | None = Field(
        None, description="Shadow hashes were purged under the retention rule."
    )
    pages_done: int | None = None
    rows_done: int | None = None
    progress_watermark: str | None = None
    parity_id: int | None = Field(
        None, description="Parity jobs only: the run's id, for /ingest/parity/{parity_id}."
    )
    full_compare: FullCompareOut | None = Field(
        None, description="full_compare jobs only: pass and sweep progress."
    )


class JobControlOut(BaseModel):
    """One entry of a job's control history (``landing.ingest_job_control``, append-only)."""

    control_id: int
    action: ControlAction = Field(
        description="pause, resume or cancel; or merge: a start request coalesced into this QUEUED "
        "job and changed it (actor = the merging requester, outcome applied, changed_fields says "
        "what). A coalesce that changes nothing is not recorded."
    )
    outcome: ControlOutcome = Field(
        description="applied: took effect at once; requested: recorded on a running job, applied "
        "between pages; honoured: a worker applied an earlier request (actor = who asked); noop; "
        "refused (see error_code); dropped: an earlier request that never took effect (the job "
        "finished, failed or ran out of attempts first; actor = who asked)."
    )
    actor: str = Field(description="Audit actor, 'app/person', 'cli/person' or 'scheduler'.")
    error_code: str | None = Field(None, description="Set for refused, e.g. invalid_job_state.")
    changed_fields: list[str] | None = Field(
        None,
        description="Set for merge only: the NAMES of the job fields the merge changed (kind, "
        "priority, start_watermark, not_before), never their values.",
    )
    request_id: str | None = Field(None, description="The API request that made the call, if any.")
    at: datetime


class JobControlList(BaseModel):
    job_id: int
    items: list[JobControlOut] = Field(description="Oldest first (ascending control_id).")
    next_cursor: str | None = Field(
        None, description="Pass as ?cursor= for the next page; null on the last page."
    )


class JobPage(BaseModel):
    items: list[JobOut]
    next_cursor: str | None = Field(
        None, description="Pass as ?cursor= for the next page; null on the last page."
    )


class SideIn(BaseModel):
    """A parity side: a feed's current landing state, or the shadow record of a job."""

    model_config = ConfigDict(extra="forbid")

    source_system: SafeName | None = Field(
        None, description=f"Current-state side: the feed's source system. {CONTROL_CHARS_RULE}"
    )
    entity: SafeName | None = Field(
        None, description=f"Current-state side: the feed's entity. {CONTROL_CHARS_RULE}"
    )
    shadow_job_id: int | None = Field(
        None, description="Shadow side: a succeeded, unpurged shadow job (instead of a feed)."
    )


class ParityIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    left: SideIn
    right: SideIn
    compare_mode: CompareMode = Field(
        "payload_hash",
        description="projection_hash compares two shadow runs through each loader's projection.",
    )
    key_map: SafeName | None = Field(
        None,
        description=f"Name of a registered key map translating left to right. {CONTROL_CHARS_RULE}",
    )


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: RequestableJobKind = Field(examples=["backfill"])
    source_system: SafeText = Field(
        min_length=1,
        max_length=100,
        description=f"For a parity job, the LEFT feed's source system. {CONTROL_CHARS_RULE}",
        examples=["salesforce"],
    )
    entity: SafeText = Field(
        min_length=1,
        max_length=100,
        description=f"For a parity job, the LEFT feed's entity. {CONTROL_CHARS_RULE}",
        examples=["account"],
    )
    start_watermark: SafeWatermark | None = Field(
        None,
        min_length=1,
        description="Override the start point. manual and shadow only. Not empty: an empty start "
        "point would silently reload the whole source (omit the field to start where the feed "
        f"left off). {CONTROL_CHARS_RULE}",
    )
    window_from: AwareDatetime | None = Field(
        None,
        description="Backfill start, inclusive, with a UTC offset. backfill only.",
        examples=["2026-01-01T00:00:00Z"],
    )
    window_to: AwareDatetime | None = Field(
        None,
        description="Backfill end, exclusive, with a UTC offset. backfill only.",
        examples=["2026-02-01T00:00:00Z"],
    )
    priority: int | None = Field(
        None,
        ge=0,
        le=32767,
        description="Higher runs first. A value above the server's cap is refused (422 "
        "invalid_job_request), not lowered to it.",
    )
    parity: ParityIn | None = Field(None, description="Required for, and only for, parity jobs.")


class JobStarted(BaseModel):
    job: JobOut
    created: bool = Field(description="True when a new job row was inserted.")
    coalesced: bool = Field(
        description="True when the request was merged into (or answered by) the feed's already "
        "active, equivalent job."
    )
    merged_fields: list[str] | None = Field(
        None,
        description="Set when the request was merged into a queued job and changed it: the NAMES "
        "of the job fields that changed (kind, priority, start_watermark, not_before), never "
        "their values. null otherwise (nothing merged, or the job is new).",
    )


class IngestStatus(BaseModel):
    queued: int
    queued_due: int
    running: int
    paused: int
    expired_leases: int
    oldest_due_age: timedelta | None = None


class FeedPause(BaseModel):
    model_config = ConfigDict(extra="forbid")

    until: AwareDatetime | None = Field(
        None,
        description="Pause until this time (with a UTC offset, in the future, at most "
        f"{MAX_PAUSE_DAYS} days ahead). Omit to switch the feed off until it is resumed.",
        examples=["2026-12-01T00:00:00Z"],
    )

    @field_validator("until")
    @classmethod
    def _in_the_future(cls, value: datetime | None) -> datetime | None:
        if value is not None:
            now = datetime.now(UTC)
            if value <= now:
                raise PydanticCustomError("until_in_past", "until must be in the future")
            if value > now + MAX_PAUSE_SPAN:
                raise PydanticCustomError(
                    "until_too_far", f"until must be at most {MAX_PAUSE_DAYS} days ahead"
                )
        return value


class ParityRunOut(BaseModel):
    parity_id: int
    job_id: int
    status: ParityStatus
    compare_mode: CompareMode = Field(
        description="projection_hash: normalized projections were compared, not raw payloads."
    )
    key_map: str | None = None
    left_source_system: str
    left_entity: str
    left_shadow_job_id: int | None = None
    right_source_system: str
    right_entity: str
    right_shadow_job_id: int | None = None
    matched: int
    missing_left: int
    missing_right: int
    differing: int
    truncated: bool = Field(
        False,
        description="The run found more differences than CEM_INGEST_PARITY_MAX_DIFFS and stopped "
        "(status failed): only the first diffs found are stored, and the counts are those of the "
        "part compared before it stopped (lower bounds).",
    )
    error: str | None = None
    started_at: datetime
    finished_at: datetime | None = None


class ParityDiffOut(BaseModel):
    parity_diff_id: int
    diff_kind: DiffKind
    left_key: str | None = None
    right_key: str | None = None
    left_hash: str | None = Field(None, description="Hex.")
    right_hash: str | None = Field(None, description="Hex.")


class ParityDiffPage(BaseModel):
    compare_mode: CompareMode
    items: list[ParityDiffOut]
    limit: int
    next_cursor: str | None = Field(
        None, description="Pass as ?cursor= for the next page; null on the last page."
    )
