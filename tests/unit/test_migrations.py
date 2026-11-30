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
        "mig0007", REPO / "migrations" / "versions" / "0007_schema_rev10.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _fake_0007_op(
    statements: list[str], *, count: int = 0, index_state: tuple[bool, str] | None = None
) -> SimpleNamespace:
    """An `op` that records what the wrapper sends, in order. `count` is what every pre-flight
    query returns; `index_state` is the (valid, definition) of an index that already exists."""

    class Cursor:
        def execute(self, sql: str) -> None:
            statements.append("FILE " + sql)

        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

    class Result:
        def scalar_one(self) -> int:
            return count

        def first(self) -> tuple[bool, str] | None:
            return index_state

    class Bind:
        connection = SimpleNamespace(
            driver_connection=SimpleNamespace(cursor=Cursor, autocommit=False)
        )

        def execute(self, clause: Any, params: Any = None) -> Result:
            statements.append(str(clause))
            return Result()

    class Context:
        @contextmanager
        def autocommit_block(self) -> Iterator[None]:
            statements.append("-- autocommit begins")
            yield
            statements.append("-- autocommit ends")

    return SimpleNamespace(
        get_bind=lambda: Bind(),
        get_context=lambda: Context(),
        execute=lambda sql: statements.append(str(sql)),
    )


def test_0007_wrapper_runs_preflight_unique_index_file_indexes_and_one_validate_per_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_0007()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0007_op(statements))
    mod.upgrade()

    def at(prefix: str) -> int:
        return next(i for i, s in enumerate(statements) if s.startswith(prefix))

    preflight = [
        s for s in statements[: at("-- autocommit begins")] if s.startswith("SELECT count")
    ]
    assert (
        len(preflight) == len(mod.URL_COLUMNS) + 2
    )  # URL columns, queue rows, duplicate proposals
    unique = at("CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS identity_link_open_proposal_uq")
    file_at = at("FILE ")
    first_block_end = at("-- autocommit ends")
    # pre-flight, then the unique index (autocommit), then the file in the migration's transaction
    assert max(i for i, s in enumerate(statements) if s.startswith("SELECT count")) < at(
        "-- autocommit begins"
    )
    assert unique < first_block_end < file_at
    built = [s for s in statements[file_at:] if "CREATE INDEX CONCURRENTLY" in s]
    assert sorted(re.search(r"EXISTS (\w+)", s).group(1) for s in built) == [  # type: ignore[union-attr]
        "load_batch_success_idx",
        "rebuild_queue_customer_idx",
        "rebuild_queue_done_idx",
        "rebuild_queue_identity_idx",
        "rebuild_queue_scope_day_idx",
        "source_identity_sfkey_idx",
    ]
    dropped = [s for s in statements[file_at:] if s.startswith("DROP INDEX")]
    assert dropped == ["DROP INDEX CONCURRENTLY IF EXISTS summary.rebuild_queue_ticket_day_idx"]
    validated = [s for s in statements[file_at:] if "VALIDATE CONSTRAINT" in s]
    tables = [re.match(r"ALTER TABLE ([\w.]+) ", s).group(1) for s in validated]  # type: ignore[union-attr]
    assert len(tables) == len(set(tables)) == 10  # one ALTER (one lock, one scan) per table
    assert re.findall(r"VALIDATE CONSTRAINT (\w+)", validated[-1]) == [
        "rebuild_queue_scope_check",
        "rebuild_queue_check",
        "rebuild_queue_check1",
    ]
    # the file runs after every index it needs and before every VALIDATE
    assert statements.index(validated[0]) > file_at
    offending = [s for s in statements if not s.startswith("FILE ") and _SESSION_STATE.search(s)]
    assert offending == []


def test_0007_sql_file_is_transaction_scoped_and_has_no_session_state() -> None:
    sql = (REPO / "migrations" / "sql" / "0007_schema_rev10.sql").read_text(encoding="utf-8")
    code = re.sub(r"(?m)--[^\n]*$", "", sql)
    # statement-level SET / RESET end in ';' (a function's own SET clause does not)
    assert re.findall(r"(?im)^\s*(?:RESET\b[^;\n]*;|SET\s+(?!LOCAL\b)[^;\n]*;)", code) == []
    assert re.findall(r"(?im)^\s*(?:BEGIN|COMMIT|ROLLBACK)\s*;", code) == []
    assert "CONCURRENTLY" not in code.upper()  # the builds belong to the wrapper
    assert code.lstrip().startswith(
        "SET LOCAL lock_timeout = '5s';\nSET LOCAL timezone = 'UTC';\nSET LOCAL datestyle = 'ISO, MDY';"
    )


def test_0007_preflight_names_every_problem_and_no_value(monkeypatch: pytest.MonkeyPatch) -> None:
    from alembic.util import CommandError

    mod = _load_0007()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0007_op(statements, count=3))
    with pytest.raises(CommandError) as caught:
        mod.upgrade()
    message = str(caught.value)
    assert message.startswith("0007 pre-flight: ")
    for table, col in mod.URL_COLUMNS:
        assert f"{table}.{col}: 3 row(s) are not an http(s) URL" in message
    assert "summary.rebuild_queue: 3 row(s)" in message
    assert "core.identity_link: 3 group(s) of duplicate open proposals" in message
    assert message.endswith("see README 'Deploying migrations'")
    assert not any(s.startswith(("CREATE", "FILE", "-- autocommit")) for s in statements)


@pytest.mark.parametrize(
    ("state", "name", "rebuilt"),
    [
        (
            (False, "CREATE INDEX x ON t (a, queued_xid)"),
            "rebuild_queue_identity_idx",
            True,
        ),  # invalid leftover
        (
            (True, "CREATE INDEX x ON t (source_identity_id)"),
            "rebuild_queue_identity_idx",
            True,
        ),  # old shape
        (
            (True, "CREATE INDEX x ON t (a, queued_xid)"),
            "rebuild_queue_identity_idx",
            False,
        ),  # already right
        (
            (True, "CREATE INDEX x ON t (a DESC)"),
            "load_batch_success_idx",
            True,
        ),  # old shape, no NULLS LAST
        ((True, "CREATE INDEX x ON t (a DESC NULLS LAST)"), "load_batch_success_idx", False),
    ],
)
def test_0007_replaces_an_invalid_or_old_index_before_building_it(
    monkeypatch: pytest.MonkeyPatch, state: tuple[bool, str], name: str, rebuilt: bool
) -> None:
    mod = _load_0007()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0007_op(statements, index_state=state))
    entry = next(e for e in mod._INDEXES if e[2] == name)
    mod._build_index(*entry)
    drops = [s for s in statements if s.startswith("DROP INDEX")]
    assert (drops != []) is rebuilt
    assert any(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name}" in s for s in statements)


def test_0007_drops_the_invalid_leftover_of_a_failed_build_and_reraises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_0007()
    statements: list[str] = []
    fake = _fake_0007_op(statements)

    def execute(sql: str) -> None:
        statements.append(str(sql))
        if sql.startswith("CREATE UNIQUE"):
            raise RuntimeError("could not create unique index")

    fake.execute = execute
    monkeypatch.setattr(mod, "op", fake)
    schema, table, name, definition, marker = mod.UNIQUE_INDEX
    with pytest.raises(RuntimeError, match="could not create unique index"):
        mod._build_index(schema, table, name, definition, marker, unique=True)
    assert statements[-1] == f"DROP INDEX CONCURRENTLY IF EXISTS {schema}.{name}"


def test_0007_refuses_to_run_the_file_in_autocommit(monkeypatch: pytest.MonkeyPatch) -> None:
    from alembic.util import CommandError

    mod = _load_0007()
    statements: list[str] = []
    fake = _fake_0007_op(statements)
    monkeypatch.setattr(mod, "op", fake)
    original = fake.get_bind

    def autocommit_bind() -> Any:
        bind = original()
        bind.connection.driver_connection.autocommit = True
        return bind

    fake.get_bind = autocommit_bind
    with pytest.raises(CommandError, match="outside a transaction"):
        mod.upgrade()
    assert not any(s.startswith("FILE ") for s in statements)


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
