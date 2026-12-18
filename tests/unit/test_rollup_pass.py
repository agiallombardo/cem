"""Failure isolation and pacing of the rollup pass and loop (no database: ``rollup_table`` is replaced)."""

from __future__ import annotations

import asyncio
from datetime import date
from typing import Any

import pytest

from cem.config import Settings
from cem.summary import rollup
from cem.summary.rollup import RollupFailedError, TableResult, rollup_loop, rollup_pass


def _settings(**kw: Any) -> Settings:
    return Settings(_env_file=None, **kw)


def _result(name: str, capped: bool = False) -> TableResult:
    return TableResult(name, 1, 1, 0, 1, capped)


async def test_one_failing_table_does_not_skip_the_others_and_is_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    async def fake(engine: Any, settings: Any, spec: Any, today: date, starts: Any = None) -> Any:
        seen.append(spec.name)
        if spec.name == "ticket_daily":
            raise OSError("boom")
        return _result(spec.name)

    monkeypatch.setattr(rollup, "rollup_table", fake)
    with pytest.raises(RollupFailedError) as info:
        await rollup_pass(None, _settings())  # type: ignore[arg-type]
    assert seen == ["ticket_daily", "alert_daily", "alert_step_daily"]
    assert info.value.tables == ["ticket_daily"]


async def test_loop_survives_a_failing_pass_and_pauses_briefly_after_a_capped_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    stop = asyncio.Event()
    waits: list[float] = []

    async def fake(engine: Any, settings: Any, spec: Any, today: date, starts: Any = None) -> Any:
        nonlocal calls
        calls += 1
        if calls <= 3:  # the whole first pass fails
            raise OSError("down")
        if calls == 4:
            return _result(spec.name, capped=True)
        stop.set()
        return _result(spec.name)

    real_wait_for = asyncio.wait_for

    async def spy(aw: Any, secs: float) -> Any:
        waits.append(secs)
        return await real_wait_for(aw, 0.001)

    monkeypatch.setattr(rollup, "rollup_table", fake)
    monkeypatch.setattr(rollup.asyncio, "wait_for", spy)
    await rollup_loop(None, _settings(rollup_interval_s=3600), stop)  # type: ignore[arg-type]
    assert waits[0] == 3600  # failed pass: the normal interval, and the loop went on
    assert waits[1] == rollup.CAPPED_PAUSE_S  # capped pass: a short pause
