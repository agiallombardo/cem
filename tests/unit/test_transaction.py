import pytest

from cem.db.transaction import SESSION_SETTINGS_SQL, transaction
from tests.conftest import FakeEngine


async def test_first_statement_sets_utc_iso_and_actor() -> None:
    engine = FakeEngine()
    async with transaction(engine, "jane@msp.example") as conn:  # type: ignore[arg-type]
        await conn.execute("SELECT 2")  # type: ignore[arg-type]
    sql, params = engine.conn.calls[0]
    assert sql == str(SESSION_SETTINGS_SQL)
    assert "set_config('TimeZone', 'UTC', true)" in sql
    assert "set_config('DateStyle', 'ISO, MDY', true)" in sql
    assert "set_config('cem.actor', :actor, true)" in sql
    assert params == {"actor": "jane@msp.example"}
    assert engine.conn.calls[1][0] == "SELECT 2"


@pytest.mark.parametrize("actor", ["", "   "])
async def test_blank_actor_is_refused_before_any_statement(actor: str) -> None:
    engine = FakeEngine()
    with pytest.raises(ValueError, match="actor"):
        async with transaction(engine, actor):  # type: ignore[arg-type]
            pass
    assert engine.conn.calls == []
