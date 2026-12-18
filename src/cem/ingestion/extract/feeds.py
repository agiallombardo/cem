"""The two feeds dlt extracts: field allow-lists, field rules and staging column types.

Field names are the CEM names the sources emit. Allow-list: no free text (description, notes,
comments) and no personal data (contact, caller, assignee, e-mail, phone, address).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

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
