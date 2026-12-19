"""ServiceNow managed security services cases, staged by dlt: changes since the cursor."""

from __future__ import annotations

from typing import ClassVar

from cem.ingestion.extract import SERVICENOW_MSS_CASE, FeedConfig
from cem.ingestion.registry import register
from cem.ingestion.staged import StagedLoader


@register
class ServiceNowMssCaseLoader(StagedLoader):
    source_system: ClassVar[str] = "servicenow"
    entity: ClassVar[str] = "mss_case"
    role: ClassVar[str | None] = None  # landed and left alone
    load_kind: ClassVar[str] = "delta"
    feed: ClassVar[FeedConfig] = SERVICENOW_MSS_CASE
