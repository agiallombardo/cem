"""``LandingStore.write_records`` takes its row locks in key order (no deadlock between lanes)."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from cem.ingestion.base import SourceRecord
from cem.ingestion.runner import prepare_row
from cem.ingestion.store import FeedInfo, LandingStore


class _Conn:
    def __init__(self) -> None:
        self.params: list[dict[str, Any]] = []

    async def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> Any:
        self.params.append(params or {})
        return SimpleNamespace(
            scalars=lambda: SimpleNamespace(all=lambda: []), rowcount=0, all=lambda: []
        )


@pytest.mark.parametrize("backfill", [False, True])
async def test_current_state_arrays_are_sorted_by_key(backfill: bool) -> None:
    conn = _Conn()
    feed = FeedInfo(1, 10, "account", "landing", True, None)
    rows = [prepare_row(SourceRecord(k, {"v": 1})) for k in ("m", "z", "a", "k")]
    await LandingStore(conn).write_records(  # type: ignore[arg-type]
        feed, 1, rows, datetime.now(UTC), backfill=backfill
    )
    keys = conn.params[0]["keys"]
    assert keys == ["a", "k", "m", "z"]
    assert conn.params[0]["hashes"] == [
        r.payload_hash for r in sorted(rows, key=lambda r: r.record.source_key)
    ]  # hashes stay aligned with their keys


def test_the_cursor_is_stamped_with_the_database_clock() -> None:
    from cem.ingestion.store import _SAVE_CURSOR

    sql = str(_SAVE_CURSOR)
    assert "now()" in sql and ":now" not in sql


def test_control_locks_the_job_row_without_blocking_key_share() -> None:
    from cem.ingestion.jobs import _GET_LOCK

    assert str(_GET_LOCK).rstrip().endswith("FOR NO KEY UPDATE")
