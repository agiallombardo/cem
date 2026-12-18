"""Salesforce accounts, staged by dlt. A full listing: deletions show only by absence."""

from __future__ import annotations

from typing import ClassVar

from cem.ingestion.extract import SALESFORCE_ACCOUNT, FeedConfig
from cem.ingestion.registry import register
from cem.ingestion.staged import StagedLoader


@register
class SalesforceAccountLoader(StagedLoader):
    source_system: ClassVar[str] = "salesforce"
    entity: ClassVar[str] = "account"
    role: ClassVar[str | None] = "account"
    load_kind: ClassVar[str] = "full_compare"
    feed: ClassVar[FeedConfig] = SALESFORCE_ACCOUNT
