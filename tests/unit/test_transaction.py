import pytest

from cem.db.transaction import SESSION_SETTINGS_SQL, SESSION_SETTINGS_TIMEOUT_SQL, transaction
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


async def test_no_statement_timeout_by_default() -> None:
    engine = FakeEngine()
    async with transaction(engine, "jane@msp.example"):  # type: ignore[arg-type]
        pass
    sql, params = engine.conn.calls[0]
    assert "statement_timeout" not in sql
    assert "timeout" not in params


async def test_statement_timeout_is_transaction_local_in_the_same_statement() -> None:
    engine = FakeEngine()
    async with transaction(engine, "jane@msp.example", statement_timeout_ms=15000):  # type: ignore[arg-type]
        pass
    sql, params = engine.conn.calls[0]
    assert sql == str(SESSION_SETTINGS_TIMEOUT_SQL)
    assert "set_config('statement_timeout', :timeout_ms, true)" in sql
    assert "set_config('cem.actor', :actor, true)" in sql
    assert params == {"actor": "jane@msp.example", "timeout_ms": "15000"}
    assert len(engine.conn.calls) == 1


@pytest.mark.parametrize("ms", [None, 0])
async def test_none_or_zero_timeout_leaves_behaviour_unchanged(ms: int | None) -> None:
    engine = FakeEngine()
    async with transaction(engine, "jane", statement_timeout_ms=ms):  # type: ignore[arg-type]
        pass
    assert engine.conn.calls[0][0] == str(SESSION_SETTINGS_SQL)
