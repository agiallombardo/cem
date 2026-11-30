from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field

from cem.schemas.types import BatchStatus, FeedHealth


class FeedHealthRow(BaseModel):
    """One row of ``landing.v_feed_health`` (intervals serialize as ISO 8601 durations)."""

    model_config = ConfigDict(extra="ignore")

    feed_id: int
    source_system: str
    entity: str
    lands_in: str
    expected_interval: timedelta
    late_after: timedelta
    owner_team: str | None = None
    last_run_status: BatchStatus | None = None
    last_run_started_at: datetime | None = None
    last_run_finished_at: datetime | None = None
    last_success_at: datetime | None = None
    since_last_success: timedelta | None = None
    last_failure_at: datetime | None = None
    last_error: str | None = None
    consecutive_failures: int = 0
    running_since: datetime | None = None
    last_success_rows_received: int | None = None
    rows_received_24h: int | None = None
    rows_rejected_24h: int | None = None
    reject_ratio_24h: Decimal | None = None
    open_rejected_rows: int = 0
    cursor_watermark: str | None = None
    health: FeedHealth
    health_reason: str


class LateFeedRow(FeedHealthRow):
    """One row of ``landing.v_late_feed``: the health row plus how overdue it is."""

    overdue_by: timedelta | None = None


class FeedState(BaseModel):
    """A feed's current state, returned by pause and resume."""

    source_system: str
    entity: str
    is_enabled: bool = Field(description="False while the feed is switched off.")
    paused_until: datetime | None = Field(None, description="Set while paused until a time.")
    health: FeedHealth
