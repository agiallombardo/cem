"""The read API's per-transaction statement timeout."""

from __future__ import annotations

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from cem.api.auth import Caller
from cem.api.deps import read_conn
from cem.config import Settings
from cem.db.errors import db_error_details, is_db_unavailable
from cem.db.transaction import transaction

pytestmark = pytest.mark.integration


def _caller() -> Caller:
    return Caller(app="t", person=None)


async def test_read_conn_sets_a_transaction_local_statement_timeout(engine: AsyncEngine) -> None:
    settings = Settings(_env_file=None, api_read_statement_timeout_ms=300)  # type: ignore[call-arg]
    gen = read_conn(_caller(), engine, settings)
    conn = await anext(gen)
    assert (await conn.execute(text("SHOW statement_timeout"))).scalar_one() == "300ms"
    with pytest.raises(DBAPIError) as info:
        await conn.execute(text("SELECT pg_sleep(5)"))
    assert is_db_unavailable(info.value)  # the API answers 503, not 500
    assert db_error_details(info.value)[0] == "57014"  # and names it query_timeout, not an outage
    await gen.aclose()
    # transaction-local: the pooled connection is back to the server default
    async with transaction(engine, "t") as other:
        assert (await other.execute(text("SHOW statement_timeout"))).scalar_one() != "300ms"
