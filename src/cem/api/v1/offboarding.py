from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query

from cem.api.auth import read_caller
from cem.api.deps import ReadConn
from cem.api.v1.customers import CursorQuery, bad_cursor
from cem.repositories import customers as repo
from cem.schemas.common import AUTHED, errors
from cem.schemas.customers import OffboardingDuePage
from cem.schemas.pagination import InvalidCursorError

router = APIRouter(dependencies=[Depends(read_caller)])


@router.get(
    "/due",
    summary="Account families that should be offboarded by contract",
    responses=errors(*AUTHED, 422),
)
async def offboarding_due(
    conn: ReadConn,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    cursor: CursorQuery = None,
) -> OffboardingDuePage:
    """``core.v_offboarding_due``: families whose contracts ended with the renewal lost and whose
    lifecycle is not yet offboarding or offboarded. Keyset-paged on the family's ``customer_id``."""
    try:
        return await repo.list_offboarding_due(conn, limit=limit, cursor=cursor)
    except InvalidCursorError:
        raise bad_cursor() from None
