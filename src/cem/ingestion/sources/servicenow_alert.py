"""ServiceNow alerts (em_alert), staged by dlt: changes since the cursor."""

from __future__ import annotations

from typing import ClassVar

from cem.ingestion.extract import SERVICENOW_ALERT, FeedConfig
from cem.ingestion.registry import register
from cem.ingestion.staged import StagedLoader


@register
class ServiceNowAlertLoader(StagedLoader):
    source_system: ClassVar[str] = "servicenow"
    entity: ClassVar[str] = "alert"
    role: ClassVar[str | None] = None  # landed and left alone
    load_kind: ClassVar[str] = "delta"
    feed: ClassVar[FeedConfig] = SERVICENOW_ALERT
