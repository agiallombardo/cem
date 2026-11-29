from __future__ import annotations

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
