from __future__ import annotations

from datetime import date, datetime

from pydantic import BaseModel, Field


class CustomerLookupRow(BaseModel):
    """One row of ``core.lookup_by_any_id`` (its RETURNS TABLE columns, in order).

    Columns are nullable where the function LEFT JOINs (an identity with no customer yet).
    """

    customer_id: int | None = Field(description="Hub customer, if the identity is linked.")
    customer_name: str | None
    lifecycle_status: str | None
    source_system: str = Field(examples=["salesforce"])
    entity_kind: str = Field(examples=["account"])
    source_key: str = Field(description="The record's key in its source system.")
    source_name: str | None
    source_status: str | None
    norm_status: str | None
    is_live: bool | None
    link_is_current: bool | None
    source_url: str | None = Field(description="Link back to the source record.")
    matched_input: bool | None = Field(description="True for the identity that matched the key.")


class CustomerTicketRow(BaseModel):
    """One effective ticket (``core.v_ticket_effective``): numbers, states and a link, never content.

    The columns the catalog's ``TicketRow`` shows. No subject, description or comment exists here.
    """

    ticket_id: int
    source_system: str = Field(examples=["servicenow"])
    number: str | None = Field(description="The number people quote (``source_number``).")
    source_key: str
    norm_class: str
    norm_status: str
    source_status: str | None
    norm_severity: str
    source_severity: str | None
    origin: str
    opened_at: datetime = Field(description="Earliest open time of a migrated chain (UTC).")
    is_open: bool
    is_audit_mode: bool
    time_worked_seconds: int | None = Field(description="Effort of the whole migration chain.")
    source_url: str | None = Field(description="Link back to the source record.")


class CustomerTicketPage(BaseModel):
    items: list[CustomerTicketRow]
    next_cursor: str | None = Field(
        None, description="Pass as ?cursor= for the next page; null on the last page."
    )


class ContractRow(BaseModel):
    """One contract (``core.v_contract``): a won base deal with its term and renewal."""

    deal_id: int
    source_system: str
    deal_ref: str = Field(description="The opportunity's source key. CEM stores no deal name.")
    deal_type: str
    term_start: date
    term_end: date | None = Field(description="Null when the contract has no end date.")
    contract_status: str
    renewal_stage: str | None
    renewal_is_fallback: bool
    is_unattached_addon: bool
    source_url: str | None


class ContractList(BaseModel):
    customer_id: int = Field(description="The customer asked about, after merges.")
    root_customer_id: int = Field(description="The account family the contracts belong to.")
    items: list[ContractRow]


class OffboardingGap(BaseModel):
    """Something still live for an offboarding or offboarded customer (``core.v_offboarding_gap``)."""

    gap_kind: str = Field(
        examples=["identity_live"],
        description="identity_live, sold_line_in_term, ticket_open, automation_rule_active "
        "or child_customer_active.",
    )
    source_system: str
    reference: str
    detail: str | None
    source_url: str | None


class OffboardingGapList(BaseModel):
    customer_id: int = Field(description="The customer asked about, after merges.")
    customer_name: str
    lifecycle_status: str
    offboarded_on: date | None
    gaps: list[OffboardingGap] = Field(
        description="Empty for a customer that is not offboarding or offboarded, or has none left."
    )
    truncated: bool = Field(description="True when more gaps exist than are listed.")


class OffboardingDueRow(BaseModel):
    """An account family that should be offboarded by contract but is not marked so yet."""

    customer_id: int = Field(description="The family's top-level customer.")
    customer_name: str
    lifecycle_status: str
    last_end_date: date | None
    latest_renewal_stage: str | None
    contract_count: int


class OffboardingDuePage(BaseModel):
    items: list[OffboardingDueRow]
    next_cursor: str | None = Field(
        None, description="Pass as ?cursor= for the next page; null on the last page."
    )
