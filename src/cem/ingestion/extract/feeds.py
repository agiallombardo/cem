"""The feeds dlt extracts: field allow-lists, field rules and staging column types.

Field names are the CEM names the sources emit. Allow-list: no free text (description, notes,
comments) and no personal data (contact, caller, assignee, e-mail, phone, address).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, replace

REJECT_COLUMN = "reject_reason"
#: Position of a row in the order the source yielded it; reads are ordered and paged on it.
SEQ_COLUMN = "row_seq"

# Names dlt's snake_case convention keeps as they are, also when joined as <source>_<entity>.
_SNAKE_CASE = re.compile(r"[a-z][a-z0-9]*(_[a-z0-9]+)*")


@dataclass(frozen=True)
class FeedConfig:
    source: str
    entity: str
    key_field: str
    updated_at_field: str
    allow: tuple[str, ...]
    # field name -> dlt data type of its staging column; one entry per allow-listed field
    column_types: Mapping[str, str]
    sf_id_fields: tuple[str, ...]
    # field name -> IANA zone of the source's local time
    local_time_fields: Mapping[str, str]
    # field names that hold a calendar date ('YYYY-MM-DD', no time, no zone), staged as text
    date_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        # the table is named <source>_<entity>: a name dlt would rewrite makes read and purge
        # target a different table than the one dlt writes
        for field, name in (("source", self.source), ("entity", self.entity)):
            if not _SNAKE_CASE.fullmatch(name):
                raise ValueError(f"feed {field} must be snake_case: {name!r}")


SALESFORCE_ACCOUNT = FeedConfig(
    source="salesforce",
    entity="account",
    key_field="source_key",
    updated_at_field="source_updated_at",
    allow=("source_key", "source_name", "source_parent_key", "source_updated_at"),
    column_types={
        "source_key": "text",
        "source_name": "text",
        "source_parent_key": "text",
        "source_updated_at": "timestamp",
    },
    sf_id_fields=("source_key", "source_parent_key"),
    local_time_fields={"source_updated_at": "UTC"},
)

SERVICENOW_TICKET = FeedConfig(
    source="servicenow",
    entity="ticket",
    key_field="source_key",
    updated_at_field="source_updated_at",
    allow=(
        "source_key",
        "source_number",
        "source_class",
        "source_status",
        "source_severity",
        "source_priority",
        "source_company_key",
        "opened_at",
        "resolved_at",
        "closed_at",
        "source_updated_at",
    ),
    column_types={
        "source_key": "text",
        "source_number": "text",
        "source_class": "text",
        "source_status": "text",
        "source_severity": "text",
        "source_priority": "text",
        "source_company_key": "text",
        "opened_at": "timestamp",
        "resolved_at": "timestamp",
        "closed_at": "timestamp",
        "source_updated_at": "timestamp",
    },
    sf_id_fields=(),
    local_time_fields={
        "opened_at": "UTC",
        "resolved_at": "UTC",
        "closed_at": "UTC",
        "source_updated_at": "UTC",
    },
)

SALESFORCE_OPPORTUNITY = FeedConfig(
    source="salesforce",
    entity="opportunity",
    key_field="source_key",
    updated_at_field="source_updated_at",
    allow=(
        "source_key",
        "source_account_key",
        "source_type",
        "source_stage",
        "is_closed",
        "is_won",
        "close_date",
        "source_updated_at",
    ),
    column_types={
        "source_key": "text",
        "source_account_key": "text",
        "source_type": "text",
        "source_stage": "text",
        "is_closed": "bool",
        "is_won": "bool",
        "close_date": "text",
        "source_updated_at": "timestamp",
    },
    sf_id_fields=("source_key", "source_account_key"),
    local_time_fields={"source_updated_at": "UTC"},
    date_fields=("close_date",),
)

SALESFORCE_OPPORTUNITY_LINE = FeedConfig(
    source="salesforce",
    entity="opportunity_line",
    key_field="source_key",
    updated_at_field="source_updated_at",
    allow=(
        "source_key",
        "source_opportunity_key",
        "source_product_key",
        "quantity",
        "service_date",
        "source_updated_at",
    ),
    column_types={
        "source_key": "text",
        "source_opportunity_key": "text",
        "source_product_key": "text",
        "quantity": "double",
        "service_date": "text",
        "source_updated_at": "timestamp",
    },
    sf_id_fields=("source_key", "source_opportunity_key", "source_product_key"),
    local_time_fields={"source_updated_at": "UTC"},
    date_fields=("service_date",),
)

# source_name is the product's catalog name, not a person's
SALESFORCE_PRODUCT = FeedConfig(
    source="salesforce",
    entity="product",
    key_field="source_key",
    updated_at_field="source_updated_at",
    allow=(
        "source_key",
        "source_name",
        "source_code",
        "source_family",
        "is_active",
        "source_updated_at",
    ),
    column_types={
        "source_key": "text",
        "source_name": "text",
        "source_code": "text",
        "source_family": "text",
        "is_active": "bool",
        "source_updated_at": "timestamp",
    },
    sf_id_fields=("source_key",),
    local_time_fields={"source_updated_at": "UTC"},
)

# no node, resource, metric or message: those name hosts or hold free text
SERVICENOW_ALERT = FeedConfig(
    source="servicenow",
    entity="alert",
    key_field="source_key",
    updated_at_field="source_updated_at",
    allow=(
        "source_key",
        "source_number",
        "source_status",
        "source_severity",
        "source_tool",
        "source_incident_key",
        "source_ci_key",
        "first_event_at",
        "closed_at",
        "source_updated_at",
    ),
    column_types={
        "source_key": "text",
        "source_number": "text",
        "source_status": "text",
        "source_severity": "text",
        "source_tool": "text",
        "source_incident_key": "text",
        "source_ci_key": "text",
        "first_event_at": "timestamp",
        "closed_at": "timestamp",
        "source_updated_at": "timestamp",
    },
    sf_id_fields=(),
    local_time_fields={"first_event_at": "UTC", "closed_at": "UTC", "source_updated_at": "UTC"},
)

# Security incidents and managed security service cases are task records: the ticket's fields.
SERVICENOW_SECURITY_INCIDENT = replace(SERVICENOW_TICKET, entity="security_incident")
SERVICENOW_MSS_CASE = replace(SERVICENOW_TICKET, entity="mss_case")
