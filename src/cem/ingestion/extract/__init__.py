"""dlt extraction for the staged loaders: sources, allow-list stripping and staging.

``dlt`` is imported inside functions only, so importing this package (and ``load_sources()``) stays
cheap.
"""

from cem.ingestion.extract.feeds import (
    REJECT_COLUMN,
    SALESFORCE_ACCOUNT,
    SALESFORCE_OPPORTUNITY,
    SALESFORCE_OPPORTUNITY_LINE,
    SALESFORCE_PRODUCT,
    SEQ_COLUMN,
    SERVICENOW_ALERT,
    SERVICENOW_MSS_CASE,
    SERVICENOW_SECURITY_INCIDENT,
    SERVICENOW_TICKET,
    FeedConfig,
)
from cem.ingestion.extract.staging import (
    DltStaging,
    Extracted,
    RecordSource,
    Staging,
    get_record_source,
    register_record_source,
)

__all__ = [
    "REJECT_COLUMN",
    "SALESFORCE_ACCOUNT",
    "SALESFORCE_OPPORTUNITY",
    "SALESFORCE_OPPORTUNITY_LINE",
    "SALESFORCE_PRODUCT",
    "SEQ_COLUMN",
    "SERVICENOW_ALERT",
    "SERVICENOW_MSS_CASE",
    "SERVICENOW_SECURITY_INCIDENT",
    "SERVICENOW_TICKET",
    "DltStaging",
    "Extracted",
    "FeedConfig",
    "RecordSource",
    "Staging",
    "get_record_source",
    "register_record_source",
]
