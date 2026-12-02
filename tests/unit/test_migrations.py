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
    assert len(validated) == 1  # one ALTER, one scan of load_batch
    assert re.findall(r"VALIDATE CONSTRAINT (\w+)", validated[0]) == [
        "load_batch_status_check",
        "load_batch_check",
        "load_batch_check1",
    ]
    offending = [s for s in statements if _SESSION_STATE.search(s)]
    assert offending == []


def _load_0007() -> Any:
    spec = importlib.util.spec_from_file_location(
        "mig0007", REPO / "migrations" / "versions" / "0007_reject_dedupe.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_0007_runs_one_file_in_the_alembic_transaction_and_is_forward_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_0007()
    assert (mod.revision, mod.down_revision) == ("0007", "0006")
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

    monkeypatch.setattr(mod, "op", SimpleNamespace(get_bind=lambda: Bind()))
    mod.upgrade()
    assert len(statements) == 1  # the whole file in one execute, inside Alembic's transaction
    sql = statements[0]
    assert _SESSION_STATE.search(sql) is None
    assert not re.search(r"(?im)^\s*(BEGIN|COMMIT|ROLLBACK)\b", sql)
    code = re.sub(r"(?m)^--.*$", "", sql)
    assert "CONCURRENTLY" not in code  # it cannot run in a transaction, and must not half-apply
    # order: the timeout, then the lock, then the UPDATE, then the index
    order = [
        code.index("SET LOCAL lock_timeout"),
        code.index(
            "SET LOCAL timezone = 'UTC'"
        ),  # the table's UTC guard needs both, even for 0 rows
        code.index("SET LOCAL datestyle = 'ISO, MDY'"),
        code.index("LOCK TABLE landing.rejected_row IN SHARE ROW EXCLUSIVE MODE"),
        code.index("UPDATE landing.rejected_row r SET resolved_at"),
        code.index("CREATE UNIQUE INDEX rejected_row_open_key_idx"),
    ]
    assert order == sorted(order)
    assert "DELETE" not in code.upper()  # the extras are resolved, not deleted
    with pytest.raises(NotImplementedError, match="forward-fix only"):
        mod.downgrade()


def test_0007_blank_key_predicate_is_one_text_in_the_sql_the_code_and_the_readme() -> None:
    """The index, the migration's UPDATE, the code's ON CONFLICT and prefilter, and the README's pre-flight
    must say the same thing, or the upsert cannot use the index (SQLSTATE 42P10) or the migration and
    the code disagree about which rows are keys."""
    from cem.ingestion.store import OPEN_KEY_PREDICATE

    sql = (REPO / "migrations" / "sql" / "0007_reject_dedupe.sql").read_text(encoding="utf-8")
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    assert sql.count(OPEN_KEY_PREDICATE) == 2  # the migration's UPDATE and the index
    assert readme.count(OPEN_KEY_PREDICATE) == 1  # the pre-flight
    assert "[[:space:]]" not in OPEN_KEY_PREDICATE  # no locale-dependent class


@pytest.mark.parametrize(
    "bad_url", ["mysql://u:PWCANARY@h/d", "postgresql+psycopg://u:PWCANARY@h:notaport/d"]
)
def test_env_py_reports_a_bad_database_url_as_a_command_error(
    monkeypatch: pytest.MonkeyPatch, bad_url: str
) -> None:
    """R5-6: a wrong or malformed CEM_DATABASE_URL reaches the operator as an Alembic CommandError
    that names the setting and never holds the value, not as a traceback. No database is needed:
    env.py fails before it connects."""
    from alembic import command
    from alembic.config import Config
    from alembic.util import CommandError

    from cem.config import get_settings

    monkeypatch.setenv("CEM_ENVIRONMENT", "dev")
    monkeypatch.setenv("CEM_DATABASE_URL", bad_url)
    get_settings.cache_clear()
    cfg = Config(str(REPO / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO / "migrations"))
    try:
        with pytest.raises(CommandError) as caught:
            command.upgrade(cfg, "head")
    finally:
        get_settings.cache_clear()
    assert "CEM_DATABASE_URL" in str(caught.value)
    assert "PWCANARY" not in str(caught.value)
    assert "PWCANARY" not in repr(caught.value.__cause__)
