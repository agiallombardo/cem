"""Migration wrappers that run raw SQL through the driver connection: the baseline (0001) and the review fixes (0002)."""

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


# ---- 0008: the version lock (M1) and the dependents of the dropped objects (H2) -------------------------------------


def test_0002_runs_two_files_in_two_transactions_validating_between_them_and_is_the_only_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    spec = importlib.util.spec_from_file_location(
        "mig0002", REPO / "migrations" / "versions" / "0002_review_fixes.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert (mod.revision, mod.down_revision) == ("b0002", "b0001")
    script = ScriptDirectory.from_config(Config(str(REPO / "alembic.ini")))
    assert script.get_heads() == ["b0002"]

    statements: list[str] = []
    in_autocommit: list[bool] = []
    state = {"autocommit": False}

    class Cursor:
        def execute(self, sql: str) -> None:
            statements.append(sql)
            in_autocommit.append(state["autocommit"])

        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

    class Bind:
        connection = SimpleNamespace(driver_connection=SimpleNamespace(cursor=Cursor))

    class Context:
        @contextmanager
        def autocommit_block(self) -> Iterator[None]:
            state["autocommit"] = True
            try:
                yield
            finally:
                state["autocommit"] = False

    def execute(sql: str) -> None:
        statements.append(str(sql))
        in_autocommit.append(state["autocommit"])

    monkeypatch.setattr(
        mod,
        "op",
        SimpleNamespace(get_bind=lambda: Bind(), get_context=lambda: Context(), execute=execute),
    )
    mod.upgrade()
    assert len(statements) == 3
    # the source_system file commits (autocommit_block ends its transaction), VALIDATE runs outside any
    # transaction, then the main file runs in a new one: no lock of the first is held by the second
    assert in_autocommit == [False, True, False]
    assert re.findall(r"VALIDATE CONSTRAINT (\w+)", statements[1]) == [
        "source_system_key_format_check"
    ]
    first, _, main = (re.sub(r"(?m)--.*$", "", x) for x in statements)
    assert "ALTER TABLE core.source_system" in first
    assert "ALTER TABLE core.source_system" not in main
    assert "landing.ingest_job" not in first
    for code in (first, main):
        # a lock_timeout before the first statement that takes a table lock
        assert code.index("SET LOCAL lock_timeout") < min(
            code.index(w) for w in ("ALTER TABLE", "CREATE OR REPLACE TRIGGER") if w in code
        )
        # no session-level SET / RESET at the start of a line (a function's own `SET search_path` is not one)
        top_level = re.findall(r"(?im)^(?:RESET\b.*|SET\s+(?!LOCAL\b).*)$", code)
        assert {t.strip() for t in top_level} <= {"SET search_path = pg_catalog, pg_temp"}
        assert not re.search(r"(?im)^\s*(BEGIN\s*;|START\s+TRANSACTION|COMMIT|ROLLBACK)\b", code)
        assert "CONCURRENTLY" not in code
    assert first.count("'salesforce'") == 1  # only the data fix
    assert "'salesforce'" not in main
    with pytest.raises(NotImplementedError, match="forward-fix only"):
        mod.downgrade()


def _code(name: str) -> str:
    sql = (REPO / "migrations" / "sql" / name).read_text(encoding="utf-8")
    return re.sub(r"(?m)--[^\n]*$", "", sql)


def test_the_chain_is_the_baseline_then_the_review_fixes() -> None:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    script = ScriptDirectory.from_config(Config(str(REPO / "alembic.ini")))
    assert [r.revision for r in script.walk_revisions()] == ["b0002", "b0001"]  # head first
    assert script.get_heads() == ["b0002"]
    assert script.get_revision("b0001").down_revision is None  # type: ignore[union-attr]


def test_0001_runs_one_file_in_the_alembic_transaction_and_is_forward_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = importlib.util.spec_from_file_location(
        "mig0001", REPO / "migrations" / "versions" / "0001_baseline.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert (mod.revision, mod.down_revision) == ("b0001", None)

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
    assert statements == [(REPO / "migrations" / "sql" / "0001_baseline.sql").read_text("utf-8")]
    with pytest.raises(NotImplementedError, match="never rolled back"):
        mod.downgrade()


@pytest.mark.parametrize(
    "name",
    ["0001_baseline.sql", "0002_review_fixes.sql", "0002_review_fixes_key_format.sql"],
)
def test_the_sql_files_are_transaction_scoped_and_hold_no_session_state(name: str) -> None:
    code = _code(name)
    # a statement-level SET / RESET starts in column 0 (a function's own SET clause is indented)
    assert (
        re.findall(r"(?m)^(?:RESET\b[^;\n]*;|SET\s+(?!LOCAL\b|TRANSACTION\b)[^;\n]*;)", code) == []
    )
    assert re.findall(r"(?im)^\s*(?:BEGIN|COMMIT|ROLLBACK)\s*;", code) == []
    assert "CONCURRENTLY" not in code.upper()


def test_the_baseline_needs_only_contrib_extensions() -> None:
    """A hub installs and runs on stock PostgreSQL: the baseline creates pg_trgm and btree_gist only; TimescaleDB,
    pgvector and Apache AGE are the opt-in of `cem db extensions enable`, and nothing in the schema depends on them."""
    code = _code("0001_baseline.sql")
    assert re.findall(r"(?i)CREATE EXTENSION IF NOT EXISTS (\w+)", code) == [
        "pg_trgm",
        "btree_gist",
    ]
    assert not re.search(r"(?i)\b(timescaledb|ag_catalog|create_hypertable|agtype)\b", code)
    assert not re.search(r"(?i)\bvector\s*\(|\bpublic\.vector\b", code)


def test_the_code_predicate_is_the_baseline_index_predicate() -> None:
    """The loader spells the index predicate out (ON CONFLICT needs the same one): it must match the baseline's, apart from
    the parentheses and ::text casts that pg_dump prints, and must not use [[:space:]] (locale-dependent)."""
    import re

    from cem.ingestion.store import OPEN_KEY_PREDICATE

    baseline = (REPO / "migrations" / "sql" / "0001_baseline.sql").read_text("utf-8")
    match = re.search(
        r"CREATE UNIQUE INDEX rejected_row_open_key_idx ON .*? WHERE (.*?);\n", baseline, re.S
    )
    assert match is not None

    def normal(text: str) -> str:
        return re.sub(r"[()\s]|::text", "", text)

    in_index = normal(match.group(1).replace("(resolved_at IS NULL) AND", "", 1))
    assert normal(OPEN_KEY_PREDICATE) == in_index
    assert "[[:space:]]" not in OPEN_KEY_PREDICATE and "[[:space:]]" not in baseline
