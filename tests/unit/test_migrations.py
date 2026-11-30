"""Migration wrappers that run raw SQL through the driver connection."""

from __future__ import annotations

import importlib.util
import re
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[2]
# A session-level SET / RESET (not SET LOCAL, which ends with its transaction).
_SESSION_STATE = re.compile(r"(?im)^\s*(?:RESET\b|SET\s+(?!LOCAL\b))")


def test_0003_wrapper_issues_no_session_level_set_or_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    """X1: behind a transaction-mode pooler consecutive autocommit statements can land on different
    backends, so a session-level SET can stick on a pooled backend and its RESET can miss it. The
    wrapper (and the SQL file it executes) must issue none."""
    spec = importlib.util.spec_from_file_location(
        "mig0003", REPO / "migrations" / "versions" / "0003_stopped_runs.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    statements: list[str] = []

    class Cursor:
        def execute(self, sql: str) -> None:
            statements.append(sql)

        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

    class Bind:
        connection = SimpleNamespace(driver_connection=SimpleNamespace(cursor=Cursor))

        def execute(self, clause: Any, params: Any = None) -> Any:
            statements.append(str(clause))
            return SimpleNamespace(first=lambda: None)

    class Context:
        @contextmanager
        def autocommit_block(self) -> Iterator[None]:
            yield

    fake_op = SimpleNamespace(
        get_bind=lambda: Bind(),
        get_context=lambda: Context(),
        execute=lambda sql: statements.append(str(sql)),
    )
    monkeypatch.setattr(mod, "op", fake_op)
    mod.upgrade()
    built = [s for s in statements if "CREATE INDEX CONCURRENTLY" in s]
    assert sorted(re.search(r"EXISTS (\w+)", s).group(1) for s in built) == [  # type: ignore[union-attr]
        "load_batch_failed_idx",
        "load_batch_last_success_idx",
        "load_batch_running_idx",
    ]
    validated = [s for s in statements if "VALIDATE CONSTRAINT" in s]
    assert [s.rsplit(" ", 1)[1] for s in validated] == [
        "load_batch_status_check",
        "load_batch_check",
        "load_batch_check1",
    ]
    offending = [s for s in statements if _SESSION_STATE.search(s)]
    assert offending == []
