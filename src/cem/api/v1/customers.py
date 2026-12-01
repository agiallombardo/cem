from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query

from cem.api.auth import read_caller
from cem.api.deps import ReadConn
from cem.repositories import customers as repo
from cem.schemas.common import AUTHED, errors
from cem.schemas.customers import CustomerLookupRow
from cem.schemas.types import CONTROL_CHARS_RULE, SafeText

router = APIRouter(dependencies=[Depends(read_caller)])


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
