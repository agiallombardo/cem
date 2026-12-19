"""Salesforce opportunities, staged by dlt. A full listing: deletions show only by absence."""

from __future__ import annotations

from typing import ClassVar

from cem.ingestion.extract import SALESFORCE_OPPORTUNITY, FeedConfig
from cem.ingestion.registry import register
from cem.ingestion.staged import StagedLoader


@register
class SalesforceOpportunityLoader(StagedLoader):
    source_system: ClassVar[str] = "salesforce"
    entity: ClassVar[str] = "opportunity"
    role: ClassVar[str | None] = None  # landed and left alone
    load_kind: ClassVar[str] = "full_compare"
    feed: ClassVar[FeedConfig] = SALESFORCE_OPPORTUNITY
