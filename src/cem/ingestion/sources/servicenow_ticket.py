"""ServiceNow tickets, staged by dlt: changes since the cursor."""

from __future__ import annotations

from typing import ClassVar

from cem.ingestion.extract import SERVICENOW_TICKET, FeedConfig
from cem.ingestion.registry import register
from cem.ingestion.staged import StagedLoader


@register
class ServiceNowTicketLoader(StagedLoader):
    source_system: ClassVar[str] = "servicenow"
    entity: ClassVar[str] = "ticket"
    role: ClassVar[str | None] = "ticket"
    load_kind: ClassVar[str] = "delta"
    feed: ClassVar[FeedConfig] = SERVICENOW_TICKET
