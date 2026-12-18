from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query
from pydantic import AfterValidator, StringConstraints
from sqlalchemy.ext.asyncio import AsyncConnection

from cem.api.auth import read_caller
from cem.api.deps import ReadConn
from cem.api.errors import ApiError
from cem.repositories import customers as repo
from cem.schemas.common import AUTHED, errors
from cem.schemas.customers import (
    ContractList,
    CustomerLookupRow,
    CustomerTicketPage,
    OffboardingGapList,
)
from cem.schemas.pagination import MAX_CURSOR_LENGTH, InvalidCursorError
from cem.schemas.types import CONTROL_CHARS_RULE, SafeText, no_control_chars

router = APIRouter(dependencies=[Depends(read_caller)])

CustomerIdPath = Annotated[
    int, Path(ge=1, le=2**63 - 1, description="Hub customer id (a merged customer resolves).")
]
CursorQuery = Annotated[
    Annotated[
        str, StringConstraints(max_length=MAX_CURSOR_LENGTH), AfterValidator(no_control_chars)
    ]
    | None,
    Query(
        min_length=1,
        description="Opaque `next_cursor` of the previous page. Empty, over "
        f"{MAX_CURSOR_LENGTH} characters, or with a control character: 422 validation_error; any "
        "other bad value: 422 invalid_cursor.",
    ),
]
_CUSTOMER_404 = "No customer with this id (customer_not_found)"


def bad_cursor() -> ApiError:
    return ApiError(
        422,
        "invalid_cursor",
        "cursor is not valid; use a next_cursor from this list",
        fields=["query.cursor"],
    )


async def _customer(conn: AsyncConnection, customer_id: int) -> repo.ResolvedCustomer:
    customer = await repo.resolve_customer(conn, customer_id)
    if customer is None:
        raise ApiError(404, "customer_not_found", "no customer with this id")
    return customer


@router.get(
    "/lookup",
    summary="Find a customer by any ID from any source system",
    openapi_extra={
        "x-lint-ignore": {
            "bare-array": "Live endpoint: consumers read a JSON array, so the wire stays; a lookup "
            "returns the identities of one customer (a handful), not a growing list."
        }
    },
    responses=errors(*AUTHED, 422),
)
async def lookup(
    conn: ReadConn,
    key: Annotated[
        SafeText,
        Query(
            min_length=1,
            max_length=200,
            pattern=r"\S",  # at least one non-whitespace character
            description=f"Any source key. {CONTROL_CHARS_RULE}",
        ),
    ],
) -> list[CustomerLookupRow]:
    """Every identity of the customer the key belongs to (``core.lookup_by_any_id``).

    No match is an empty list, not a 404: a lookup is a search.
    """
    return await repo.lookup_by_any_id(conn, key.strip())


@router.get(
    "/{customer_id}/tickets",
    summary="A customer's tickets, newest first",
    responses=errors(*AUTHED, 404, 422, s404=_CUSTOMER_404),
)
async def customer_tickets(
    customer_id: CustomerIdPath,
    conn: ReadConn,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: CursorQuery = None,
) -> CustomerTicketPage:
    """Effective tickets (``core.v_ticket_effective``: a migrated ticket counts once, audit-mode and
    cut-over shadows are out) of every identity linked to the customer, merges followed. Numbers,
    states, times and a source link: no ticket content. Keyset-paged on
    ``(opened_at DESC, ticket_id DESC)``: pass ``next_cursor`` back as ``cursor`` until it is null."""
    customer = await _customer(conn, customer_id)
    try:
        return await repo.list_customer_tickets(
            conn, customer.customer_id, limit=limit, cursor=cursor
        )
    except InvalidCursorError:
        raise bad_cursor() from None


@router.get(
    "/{customer_id}/contracts",
    summary="Contracts of the customer's account family",
    responses=errors(*AUTHED, 404, 422, s404=_CUSTOMER_404),
)
async def customer_contracts(customer_id: CustomerIdPath, conn: ReadConn) -> ContractList:
    """Contracts (``core.v_contract``) attach to the top-level customer, so a child customer sees
    its family's contracts (``root_customer_id``). An open-ended contract has a null ``term_end``.
    The list is bounded by the family's won deals and is not paged."""
    customer = await _customer(conn, customer_id)
    return await repo.list_customer_contracts(conn, customer.customer_id)


@router.get(
    "/{customer_id}/offboarding-gaps",
    summary="What is still live for an offboarding customer",
    responses=errors(*AUTHED, 404, 422, s404=_CUSTOMER_404),
)
async def customer_offboarding_gaps(
    customer_id: CustomerIdPath, conn: ReadConn
) -> OffboardingGapList:
    """``core.v_offboarding_gap``: identities, sold lines in term, open tickets, active automation
    rules and active child customers. A customer that is not offboarding or offboarded has no gaps
    (an empty list, not an error). At most 500 are listed; ``truncated`` says when there are more."""
    customer = await _customer(conn, customer_id)
    return await repo.list_offboarding_gaps(conn, customer)
