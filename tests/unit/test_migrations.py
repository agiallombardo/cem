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
# SET TRANSACTION (the isolation level) ends with its transaction like SET LOCAL.
_SESSION_STATE = re.compile(r"(?im)^\s*(?:RESET\b|SET\s+(?!LOCAL\b|TRANSACTION\b))")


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


def _load_0008() -> Any:
    spec = importlib.util.spec_from_file_location(
        "mig0008", REPO / "migrations" / "versions" / "0008_schema_rev10.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _fake_0008_op(
    statements: list[str],
    *,
    count: int = 0,
    index_state: tuple[bool, str, bool] | None = None,
    verify_problems: bool = False,
    versions: tuple[str, ...] = ("0007",),
    dependents: tuple[str, ...] = (),
) -> SimpleNamespace:
    """An `op` that records what the wrapper sends, in order. `count` is what every pre-flight
    query returns; `index_state` is the (valid, definition, being built) of an index that already
    exists. Unless `verify_problems`, the final check finds every index and constraint in order. `versions` are the
    rows of alembic_version, `dependents` what the pre-flight finds that depends on the objects the file drops."""

    mod = _load_0008()
    expected = {s.name: s.indexdef for s in (mod.UNIQUE_INDEX, *mod._INDEXES)}

    class Result:
        def __init__(self, row: Any = None, many: list[Any] | None = None) -> None:
            self.row = row
            self.many = many or []

        def fetchall(self) -> list[Any]:
            return self.many

        def scalar_one(self) -> Any:
            return count if self.row is None else self.row

        def first(self) -> Any:
            return self.row

    class Cursor:
        def execute(self, sql: str) -> None:
            statements.append("FILE " + sql)

        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

    class Savepoint:
        def __enter__(self) -> Savepoint:
            statements.append("-- savepoint")
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

        def rollback(self) -> None:
            statements.append("-- savepoint rolled back")

    in_verify = {"on": False}

    class Bind:
        connection = SimpleNamespace(
            driver_connection=SimpleNamespace(cursor=Cursor, autocommit=False)
        )

        def begin_nested(self) -> Savepoint:
            in_verify["on"] = True
            return Savepoint()

        def execute(self, clause: Any, params: Any = None) -> Result:
            sql = str(clause)
            statements.append(sql)
            if "alembic_version" in sql:
                return Result(many=[(v,) for v in versions])
            if "FROM pg_depend" in sql:
                return Result(many=[(d,) for d in dependents])
            if "pg_stat_progress_create_index" in sql:  # the state of an index
                if in_verify["on"] and not verify_problems:
                    return Result((True, expected[params["name"]], False))
                if in_verify["on"]:
                    return Result(None)
                return Result(index_state)
            if "to_regclass" in sql:  # the old index
                return Result((verify_problems,)[0])
            if "convalidated" in sql:
                return Result((not verify_problems,))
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


def test_0008_wrapper_runs_preflight_unique_index_file_indexes_and_one_validate_per_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_0008()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements))
    mod.upgrade()

    def at(prefix: str) -> int:
        return next(i for i, s in enumerate(statements) if s.startswith(prefix))

    preflight = [
        s for s in statements[: at("-- autocommit begins")] if s.startswith("SELECT count")
    ] + [s for s in statements[: at("-- autocommit begins")] if s.startswith("WITH RECURSIVE")]
    assert (
        len(preflight) == len(mod.URL_COLUMNS) + 3
    )  # URL columns, queue rows, duplicate proposals, customer loops
    assert statements[0] == "SET LOCAL search_path = pg_catalog, pg_temp"
    unique = at("CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS identity_link_open_proposal_uq")
    file_at = at("FILE ")
    first_block_end = at("-- autocommit ends")
    # pre-flight, then the unique index (autocommit), then the file in the migration's transaction
    assert max(i for i, s in enumerate(statements) if s.startswith("SELECT count")) < at(
        "-- autocommit begins"
    )
    assert unique < first_block_end < file_at
    built = [s for s in statements[file_at:] if "CREATE INDEX CONCURRENTLY" in s]
    # in this order: the index that serves the trigger probes first
    assert [re.search(r"EXISTS (\w+)", s).group(1) for s in built] == [  # type: ignore[union-attr]
        "rebuild_queue_scope_day_idx",
        "source_identity_sfkey_idx",
        "rebuild_queue_done_idx",
        "rebuild_queue_identity_idx",
        "rebuild_queue_customer_idx",
        "load_batch_success_idx",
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
    # the final check comes after the last autocommit block, in the version-stamping transaction
    last_end = max(i for i, s in enumerate(statements) if s == "-- autocommit ends")
    assert statements.index("-- savepoint") > last_end
    offending = [s for s in statements if not s.startswith("FILE ") and _SESSION_STATE.search(s)]
    assert offending == []


def test_0008_the_final_check_raises_for_every_missing_piece(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from alembic.util import CommandError

    mod = _load_0008()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, verify_problems=True))
    with pytest.raises(CommandError) as caught:
        mod.upgrade()
    message = str(caught.value)
    assert message.startswith("0008 is not complete: ")
    assert "index core.identity_link_open_proposal_uq is missing" in message
    assert "index summary.rebuild_queue_scope_day_idx is missing" in message
    assert "the old index summary.rebuild_queue_ticket_day_idx still exists" in message
    assert "run `cem db upgrade` again" in message
    # the check ran inside a savepoint that was rolled back (the pinned search_path must not leak)
    assert statements[-1] == "-- savepoint rolled back"


def test_0008_indexes_are_built_in_the_documented_order_and_the_draft_names_each_one() -> None:
    mod = _load_0008()
    assert [s.name for s in mod._INDEXES] == [
        "rebuild_queue_scope_day_idx",
        "source_identity_sfkey_idx",
        "rebuild_queue_done_idx",
        "rebuild_queue_identity_idx",
        "rebuild_queue_customer_idx",
        "load_batch_success_idx",
    ]
    draft = (REPO / "docs" / "superpowers" / "specs" / "2026-11-27-cem-schema-draft.sql").read_text(
        encoding="utf-8"
    )
    for spec in (mod.UNIQUE_INDEX, *mod._INDEXES):
        # every index is the draft's own (its CREATE INDEX statement names it)
        assert f"INDEX {spec.name}" in draft or f"INDEX IF NOT EXISTS {spec.name}" in draft
        assert spec.indexdef.startswith(
            f"CREATE {'UNIQUE ' if spec.unique else ''}INDEX {spec.name} ON {spec.schema}.{spec.table} "
        )
    assert mod.UNIQUE_INDEX.unique and not any(s.unique for s in mod._INDEXES)


def _sql_code() -> str:
    sql = (REPO / "migrations" / "sql" / "0008_schema_rev10.sql").read_text(encoding="utf-8")
    return re.sub(r"(?m)--[^\n]*$", "", sql)


def test_0008_sql_file_is_transaction_scoped_and_has_no_session_state() -> None:
    code = _sql_code()
    # statement-level SET / RESET end in ';' (a function's own SET clause does not)
    assert (
        re.findall(r"(?im)^\s*(?:RESET\b[^;\n]*;|SET\s+(?!LOCAL\b|TRANSACTION\b)[^;\n]*;)", code)
        == []
    )
    assert re.findall(r"(?im)^\s*(?:BEGIN|COMMIT|ROLLBACK)\s*;", code) == []
    assert "CONCURRENTLY" not in code.upper()  # the builds belong to the wrapper
    # READ COMMITTED first (a SET TRANSACTION is refused once a query ran), then the SET LOCALs, then the locks
    assert code.lstrip().startswith(
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;\nSET LOCAL lock_timeout = '5s';\nSET LOCAL timezone = 'UTC';\nSET LOCAL datestyle = 'ISO, MDY';\n"
        "SET LOCAL search_path = pg_catalog, pg_temp;"
    )


def _locked(code: str) -> dict[str, set[str]]:
    """{lock mode: tables} of the LOCK TABLE statements of the file."""
    out: dict[str, set[str]] = {}
    for tables, mode in re.findall(r"(?is)LOCK TABLE\s+(.*?)\s+IN\s+(.*?)\s+MODE\s*;", code):
        out.setdefault(mode.upper(), set()).update(t.strip() for t in tables.split(","))
    return out


def _created_tables(code: str) -> set[str]:
    return set(re.findall(r"(?i)CREATE TABLE (?:IF NOT EXISTS )?([\w.]+)", code))


def test_0008_lock_lists_name_every_table_the_file_alters_or_attaches_triggers_to() -> None:
    code = _sql_code()
    locked = _locked(code)
    assert set(locked) == {
        "ACCESS EXCLUSIVE",
        "SHARE ROW EXCLUSIVE",
        "SHARE UPDATE EXCLUSIVE",
    }
    # what the statements need: ADD COLUMN / CONSTRAINT and DROP TRIGGER need ACCESS EXCLUSIVE, a trigger
    # needs SHARE ROW EXCLUSIVE, a comment SHARE UPDATE EXCLUSIVE
    altered = set(re.findall(r"(?i)ALTER TABLE (?:IF EXISTS )?(?:ONLY )?([\w.]+)", code))
    dropped = set(re.findall(r"(?i)DROP TRIGGER IF EXISTS \w+ ON ([\w.]+)", code))
    triggers = set(
        re.findall(
            r"(?is)CREATE (?:OR REPLACE )?(?:CONSTRAINT )?TRIGGER\s+\w+\s+[^;]*?\bON\s+([\w.]+)",
            code,
        )
    )
    comments = {
        ".".join(c.split(".")[:2]) for c in re.findall(r"(?i)COMMENT ON COLUMN ([\w.]+)", code)
    }
    new = _created_tables(code)
    exclusive = (altered | dropped) - new
    assert exclusive == locked["ACCESS EXCLUSIVE"]
    assert (triggers - new - exclusive) == locked["SHARE ROW EXCLUSIVE"]
    assert (comments - new - exclusive - triggers) == locked["SHARE UPDATE EXCLUSIVE"]
    # no table twice
    every = [t for tables in locked.values() for t in tables]
    assert len(every) == len(set(every))


def _file_views(code: str) -> set[str]:
    return set(
        re.findall(r"(?i)(?:CREATE (?:OR REPLACE )?VIEW|DROP VIEW IF EXISTS) ([\w.]+)", code)
    )


def _view_locks(code: str) -> list[str]:
    # SET SCHEMA to the view's own schema: no option, default, grant or comment is touched (see the file's header)
    found = re.findall(r"(?m)^ALTER VIEW IF EXISTS (([\w]+)\.[\w]+) SET SCHEMA (\w+);$", code)
    assert all(schema == target for _view, schema, target in found), (
        "SET SCHEMA must name the view's own schema"
    )
    return [view for view, _schema, _target in found]


def test_0008_every_view_the_file_creates_replaces_or_drops_is_locked_first_and_once() -> None:
    code = _sql_code()
    locks = _view_locks(code)
    assert len(locks) == len(set(locks))
    # every view the file touches is locked; so is every other hub view that reaches one (the integration test
    # computes that set from the catalog)
    assert _file_views(code) <= set(locks)
    assert (
        "RESET (security_barrier)" not in code
    )  # it would clear an operator's option on an unchanged view
    assert (
        "DROP DEFAULT" not in code
    )  # it would clear an operator's column default on an unchanged view
    # all view locks come before the first table lock
    assert code.index("ALTER VIEW IF EXISTS") < code.index("LOCK TABLE")
    last_view_lock = code.rindex("ALTER VIEW IF EXISTS")
    assert last_view_lock < code.index("LOCK TABLE")
    assert not re.search(r"(?i)LOCK TABLE\s+\w+\.v_", code)  # LOCK TABLE on a view recurses


def test_0008_readme_names_the_number_of_views_the_file_locks_and_changes() -> None:
    code = _sql_code()
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    assert (
        f"`ACCESS EXCLUSIVE` on {len(_view_locks(code))} views: the {len(_file_views(code))} the file replaces"
        in readme
    )
    header = (REPO / "migrations" / "sql" / "0008_schema_rev10.sql").read_text(encoding="utf-8")
    assert f"the views the file changes ({len(_file_views(code))})" in header
    assert f"({len(_view_locks(code))} views in all" in header


def test_0008_the_nine_url_columns_are_the_ones_the_file_checks() -> None:
    mod = _load_0008()
    assert mod.URL_COLUMNS == (
        ("core.source_system", "record_url_template"),
        ("core.source_identity", "source_url"),
        ("core.ticket", "source_url"),
        ("core.alert", "source_url"),
        ("core.deal", "source_url"),
        ("core.sold_line", "source_url"),
        ("core.automation_rule", "source_url"),
        ("core.health_finding", "source_url"),
        ("core.journey_event", "source_url"),
    )
    checks = re.findall(
        r"(?is)ALTER TABLE ([\w.]+) ADD CONSTRAINT \w+\s+CHECK \((\w+) IS NULL OR \2 ~\* '\^https\?://'\)",
        _sql_code(),
    )
    assert sorted(checks) == sorted(mod.URL_COLUMNS)
    validated = {t for t, _ in mod._VALIDATE}
    assert {t for t, _ in checks} <= validated


def test_0008_preflight_names_every_problem_and_no_value(monkeypatch: pytest.MonkeyPatch) -> None:
    from alembic.util import CommandError

    mod = _load_0008()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, count=3))
    with pytest.raises(CommandError) as caught:
        mod.upgrade()
    message = str(caught.value)
    assert message.startswith("0008 pre-flight: ")
    for table, col in mod.URL_COLUMNS:
        assert f"{table}.{col}: 3 row(s) are not an http(s) URL" in message
    assert "summary.rebuild_queue: 3 row(s)" in message
    assert "core.identity_link: 3 group(s) of duplicate open proposals" in message
    assert (
        "core.customer: 3 customer(s) on a loop of merged_into_customer_id / parent_customer_id"
        in message
    )
    assert message.endswith("see README 'Deploying migrations'")
    assert not any(s.startswith(("CREATE", "FILE", "-- autocommit")) for s in statements)


def _spec(mod: Any, name: str) -> Any:
    return next(s for s in (mod.UNIQUE_INDEX, *mod._INDEXES) if s.name == name)


@pytest.mark.parametrize(
    ("valid", "same_definition", "rebuilt"),
    [
        (False, True, True),  # invalid leftover
        (
            True,
            False,
            True,
        ),  # an index of that name with another definition (also a non-unique one)
        (True, True, False),  # already right
    ],
)
def test_0008_replaces_an_invalid_or_different_index_before_building_it(
    monkeypatch: pytest.MonkeyPatch, valid: bool, same_definition: bool, rebuilt: bool
) -> None:
    mod = _load_0008()
    statements: list[str] = []
    spec = _spec(mod, "rebuild_queue_identity_idx")
    state = (valid, spec.indexdef if same_definition else "CREATE INDEX x ON t (a)", False)
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, index_state=state))
    mod._build_index(spec)
    drops = [s for s in statements if s.startswith("DROP INDEX")]
    assert (drops != []) is rebuilt
    assert any(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {spec.name}" in s for s in statements)


def test_0008_a_unique_index_replaces_a_same_named_non_unique_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_0008()
    statements: list[str] = []
    other = mod.UNIQUE_INDEX.indexdef.replace("CREATE UNIQUE", "CREATE")
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, index_state=(True, other, False)))
    mod._build_index(mod.UNIQUE_INDEX)
    assert [s for s in statements if s.startswith("DROP INDEX")] == [
        "DROP INDEX CONCURRENTLY IF EXISTS core.identity_link_open_proposal_uq"
    ]


@pytest.mark.parametrize("valid", [True, False])
def test_0008_refuses_an_index_another_session_is_building(
    monkeypatch: pytest.MonkeyPatch, valid: bool
) -> None:
    from alembic.util import CommandError

    mod = _load_0008()
    statements: list[str] = []
    spec = _spec(mod, "rebuild_queue_done_idx")
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, index_state=(valid, "x", True)))
    with pytest.raises(
        CommandError, match="being built by another session; run one upgrade at a time"
    ):
        mod._build_index(spec)
    assert not any(s.startswith(("DROP", "CREATE")) for s in statements)


def test_0008_drops_the_invalid_leftover_of_a_failed_build_and_reraises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_0008()
    statements: list[str] = []
    fake = _fake_0008_op(statements)
    # after the failure the catalog shows an invalid index that nobody is building
    states = iter([None, (False, "x", False)])
    fake.get_bind = lambda: SimpleNamespace(
        execute=lambda clause, params=None: SimpleNamespace(
            first=lambda: next(states), fetchall=lambda: [("0007",)]
        )
    )

    def execute(sql: str) -> None:
        statements.append(str(sql))
        if sql.startswith("CREATE UNIQUE"):
            raise RuntimeError("could not create unique index")

    fake.execute = execute
    monkeypatch.setattr(mod, "op", fake)
    spec = mod.UNIQUE_INDEX
    with pytest.raises(RuntimeError, match="could not create unique index"):
        mod._build_index(spec)
    assert statements[-1] == f"DROP INDEX CONCURRENTLY IF EXISTS {spec.schema}.{spec.name}"


def test_0008_a_failed_build_does_not_drop_an_index_another_session_is_building(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_0008()
    statements: list[str] = []
    fake = _fake_0008_op(statements)
    states = iter([None, (False, "x", True)])
    fake.get_bind = lambda: SimpleNamespace(
        execute=lambda clause, params=None: SimpleNamespace(
            first=lambda: next(states), fetchall=lambda: [("0007",)]
        )
    )

    def execute(sql: str) -> None:
        statements.append(str(sql))
        if sql.startswith("CREATE UNIQUE"):
            raise RuntimeError("could not create unique index")

    fake.execute = execute
    monkeypatch.setattr(mod, "op", fake)
    with pytest.raises(RuntimeError, match="could not create unique index"):
        mod._build_index(mod.UNIQUE_INDEX)
    assert not any(s.startswith("DROP") for s in statements)


def test_0008_refuses_to_run_the_file_in_autocommit(monkeypatch: pytest.MonkeyPatch) -> None:
    from alembic.util import CommandError

    mod = _load_0008()
    statements: list[str] = []
    fake = _fake_0008_op(statements)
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


# ---- 0008: the version lock (M1) and the dependents of the dropped objects (H2) -------------------------------------

_LOCK = (
    "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
    "SET LOCAL lock_timeout = '5s'",
    "SELECT version_num FROM alembic_version FOR UPDATE",
)


def test_0008_the_file_and_the_final_check_start_by_locking_the_version_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """READ COMMITTED first (a SET TRANSACTION is refused once a query ran and in a subtransaction), the lock
    wait limit, then the row lock: before the file and before the final check's savepoint and checks."""
    mod = _load_0008()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements))
    mod.upgrade()
    file_at = next(i for i, s in enumerate(statements) if s.startswith("FILE "))
    assert tuple(statements[file_at - 3 : file_at]) == _LOCK
    assert statements[file_at - 4] == "-- autocommit ends"
    savepoint_at = statements.index("-- savepoint")
    assert tuple(statements[savepoint_at - 3 : savepoint_at]) == _LOCK


@pytest.mark.parametrize(
    ("versions", "found"),
    [
        (("0008",), "another upgrade finished"),
        (("0005",), "found: 0005"),
        ((), "found: no version row"),
        (("0007", "0008"), "found: 0007, 0008"),
        (("00\x1b[31m07\n",), "found: 00\\x1b[31m07\\n"),  # printed escaped, never raw
    ],
)
def test_0008_the_file_does_not_run_when_the_version_is_no_longer_0007(
    monkeypatch: pytest.MonkeyPatch, versions: tuple[str, ...], found: str
) -> None:
    from alembic.util import CommandError

    mod = _load_0008()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, versions=versions))
    with pytest.raises(CommandError) as caught:
        mod.upgrade()
    # another upgrade finished only when the table holds 0008; any other list is printed as it is
    assert str(caught.value) == (
        f"0008: the version is no longer 0007 ({found}); nothing was changed by this run"
    )
    assert not any(s.startswith(("FILE ", "DROP", "ALTER TABLE")) for s in statements)
    # the unique index step ran before (it is idempotent), the file did not
    assert any("CREATE UNIQUE INDEX CONCURRENTLY" in s for s in statements)


def test_0008_the_final_check_stops_before_its_checks_when_the_version_moved(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from alembic.util import CommandError

    mod = _load_0008()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements))
    mod.upgrade()  # fill `statements` up to the final check, then repeat the check alone with another version
    statements.clear()
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, versions=("0008",)))
    with pytest.raises(CommandError, match="the version is no longer 0007") as caught:
        mod._verify()
    assert str(caught.value).endswith("this run stamps nothing")
    assert statements == list(_LOCK)  # no savepoint, no check ran


def test_0008_preflight_reports_the_dependents_with_a_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    from alembic.util import CommandError

    mod = _load_0008()
    names = tuple(f"view public.v_{i:02d}" for i in range(12))
    monkeypatch.setattr(mod, "op", _fake_0008_op([], dependents=names))
    with pytest.raises(CommandError) as caught:
        mod.upgrade()
    assert (
        "0008 pre-flight: 12 object(s) depend on objects 0008 drops: "
        + ", ".join(names[:10])
        + " and 2 more; see README 'Deploying migrations'"
    ) == str(caught.value)
    monkeypatch.setattr(mod, "op", _fake_0008_op([], dependents=names[:2]))
    with pytest.raises(CommandError) as caught:
        mod.upgrade()
    assert (
        "2 object(s) depend on objects 0008 drops: view public.v_00, view public.v_01; see README"
        in str(caught.value)
    )


def test_0008_the_expected_dependents_are_the_files_own_views_and_the_dropped_objects_are_dropped_by_it() -> (
    None
):
    mod = _load_0008()
    code = _sql_code()
    file_views = _file_views(code)
    assert [
        d.removeprefix("view ") for d in mod.FILE_DEPENDENTS if d.startswith("view ")
    ] == sorted(d.removeprefix("view ") for d in mod.FILE_DEPENDENTS)
    for label in mod.FILE_DEPENDENTS:
        assert label.startswith("view ")
        assert label.removeprefix("view ") in file_views, f"{label} is not a view the file touches"
    for view in mod.DROPPED_VIEWS:
        assert f"DROP VIEW IF EXISTS {view};" in code
    for function in mod.DROPPED_FUNCTIONS:
        name, args = function.removesuffix(")").split("(")
        assert f"DROP FUNCTION IF EXISTS {name}({args.replace(',', ', ')});" in code


def test_0008_readme_carries_the_wrappers_own_query_and_messages() -> None:
    mod = _load_0008()
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    assert (
        f"`SET search_path = pg_catalog, pg_temp; SET quote_all_identifiers = off; {mod.DEPENDENTS_SQL};`"
        in readme
    )
    for message in (
        "0008: the version is no longer 0007 (another upgrade finished); nothing was changed by this run",
        "0008: the version is no longer 0007 (another upgrade finished); this run stamps nothing",
        "N object(s) depend on objects 0008 drops: <names>",
        "DependentObjectsStillExist [2BP01]",
        "database_unavailable: QueryCanceled",
        "database_unavailable: OperationalError",
        "0008: the version is no longer 0007 (found: 0005); nothing was changed by this run",
        "was not dropped",
        "UniqueViolation [23505] cutover_identity_window_pkey",
        "root_error_type",
    ):
        assert message in readme, message
    for name in (*mod.DROPPED_VIEWS, *(f.split("(")[0] for f in mod.DROPPED_FUNCTIONS)):
        assert name.split(".")[1] in readme


def test_0008_the_dependents_error_prints_names_with_control_characters_escaped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from alembic.util import CommandError

    mod = _load_0008()
    names = ("view public.v\x1b[31m_red\nERROR: fake", "function public.f\r\x07()")
    monkeypatch.setattr(mod, "op", _fake_0008_op([], dependents=names))
    with pytest.raises(CommandError) as caught:
        mod.upgrade()
    message = str(caught.value)
    assert message.isprintable()
    assert "view public.v\\x1b[31m_red\\nERROR: fake, function public.f\\r\\x07()" in message


def test_0008_the_preflight_and_the_final_check_switch_identifier_quoting_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_0008()
    statements: list[str] = []
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements))
    mod.upgrade()
    pins = [i for i, s in enumerate(statements) if s == mod.PIN_SEARCH_PATH]
    assert len(pins) == 2  # the pre-flight and the final check
    for at in pins:
        assert statements[at + 1] == "SET LOCAL quote_all_identifiers = off"


def test_0008_a_quoted_index_definition_is_the_same_as_the_unquoted_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """quote_all_identifiers = on makes pg_get_indexdef quote every name: not a different definition."""
    mod = _load_0008()
    statements: list[str] = []
    spec = _spec(mod, "source_identity_sfkey_idx")
    quoted = (
        'CREATE INDEX "source_identity_sfkey_idx" ON "core"."source_identity" USING "btree" '
        '(lower("core"."sf_id18"("source_key")))'
    )
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, index_state=(True, quoted, False)))
    mod._build_index(spec)
    assert not any(s.startswith("DROP") for s in statements)


@pytest.mark.parametrize("found", [("0008",), ("0005",), ()])
def test_0008_an_index_left_behind_is_not_dropped_once_the_version_moved(
    monkeypatch: pytest.MonkeyPatch, found: tuple[str, ...]
) -> None:
    """A second upgrade that began late must not drop an index of a database another upgrade stamped."""
    from alembic.util import CommandError

    mod = _load_0008()
    statements: list[str] = []
    spec = _spec(mod, "rebuild_queue_identity_idx")
    state = (False, spec.indexdef, False)  # an invalid leftover
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, index_state=state, versions=found))
    with pytest.raises(CommandError, match="the version is no longer 0007") as caught:
        mod._build_index(spec)
    assert str(caught.value).endswith(f"index {spec.schema}.{spec.name} was not dropped")
    assert not any(s.startswith(("DROP", "CREATE")) for s in statements)
    # and with the version at 0007 the same leftover is dropped (the version read is not a lock: no FOR UPDATE)
    statements.clear()
    monkeypatch.setattr(mod, "op", _fake_0008_op(statements, index_state=state))
    mod._build_index(spec)
    read = next(s for s in statements if "alembic_version" in s)
    assert "FOR UPDATE" not in read
    assert statements.index(read) < next(
        i for i, s in enumerate(statements) if s.startswith("DROP INDEX")
    )


def test_0008_readme_prints_the_seven_index_statements_the_wrapper_builds() -> None:
    """The recovery statements are the wrapper's: schema-qualified table, UNIQUE for the unique index only."""
    mod = _load_0008()
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    printed = [
        line.strip()
        for line in readme.splitlines()
        if line.strip().startswith(
            ("CREATE UNIQUE INDEX CONCURRENTLY ", "CREATE INDEX CONCURRENTLY ")
        )
    ]
    expected = [
        f"CREATE {'UNIQUE ' if s.unique else ''}INDEX CONCURRENTLY {s.name} ON {s.schema}.{s.table} {s.definition};"
        for s in (mod.UNIQUE_INDEX, *mod._INDEXES)
    ]
    assert printed == expected
    assert [s.unique for s in (mod.UNIQUE_INDEX, *mod._INDEXES)] == [True] + [False] * 6


def test_0008_the_grant_groups_are_named_alike_in_the_readme_runbook_and_the_sql_header() -> None:
    """One reader must not miss a group: every README group is in the SQL header, every group made before the upgrade is in
    runbook step 3, and ticket_read is stated where a ticket writer looks (step 3, the table, the header)."""
    import re

    readme = (REPO / "README.md").read_text(encoding="utf-8")
    header = (REPO / "migrations" / "sql" / "0008_schema_rev10.sql").read_text(encoding="utf-8")
    header = header.split("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;")[0]
    groups = re.findall(r"(?m)^-- group (\w+):", readme)
    assert groups, "no README groups found"
    after = {"cutover_new", "job_refresh", "job_purge", "job_claim", "queue_xid"}
    step3 = readme.split("\n3. Make the grants that already work at 0007")[1].split("\n4. ")[0]
    for group in groups:
        assert re.search(rf"\b{group}\b", header), f"{group} is not in the SQL header"
        if group not in after:
            assert f"`{group}`" in step3, f"{group} is not in runbook step 3"
    assert (
        "Every role that writes `core.ticket` (insert, update or delete) needs `SELECT` on `core.ticket`"
        in step3
    )
    assert (
        "| `core.ticket`: inserts, deletes, updates of a column that counts | `queue`, `ticket_read` "
        in readme
    )
    assert (
        "-- group ticket_read_cols:" in readme and "ticket_read_cols = SELECT on the six" in header
    )
    assert "| `core.ticket`: updates of any other column" in readme
    assert (
        "`ticket_read`"
        in readme.split("| `core.ticket`: updates of any other column")[1].split("\n")[0]
    )
    assert (
        "ticket_read = SELECT ON core.ticket, table level, for EVERY role that writes core.ticket"
        in header
    )
    # core.source_cutover writers: cutover_read before the upgrade (they held the queue rights at 0007), cutover_new after it
    assert (
        "| `core.source_cutover` | `cutover_read`, and `queue` unless the writer holds table-level `SELECT` and `INSERT` "
        "on `summary.rebuild_queue` (see the second note) | `cutover_new` |" in readme
    )
    assert (
        "a core.source_cutover writer held both at 0007 already and needs only cutover_read"
        in header
    )
    # the tests derive the list from the catalog, the README and the header say so
    assert "the integration tests\n-- derive the list from the catalog" in header
    assert "The integration tests derive the list from the catalog" in readme


def _flat(text: str) -> str:
    """Prose as one line: comment markers, backticks and line breaks removed (README and SQL header say it alike)."""
    import re

    text = re.sub(r"(?m)^--[ ]?", "", text).replace("`", "")
    return re.sub(r"\s+", " ", text)


def test_0008_the_column_level_queue_text_is_the_same_in_the_readme_and_the_sql_header() -> None:
    """The tables and the condition of the narrower rights on summary.rebuild_queue, the exception of core.source_cutover, the
    way out after the upgrade, the consequences of merge_cols and the wording of the 0006 triggers: each is stated alike in
    the README and the SQL header, so that a change of one is a failing test."""
    from tests.integration.grant_writers import readme_queue_lists

    readme_raw = (REPO / "README.md").read_text(encoding="utf-8")
    sql_raw = (REPO / "migrations" / "sql" / "0008_schema_rev10.sql").read_text(encoding="utf-8")
    readme = _flat(readme_raw)
    header = _flat(sql_raw.split("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;")[0])
    # the tables: step 3 and the SQL header list nine; the first note and its rows are the eight without core.source_cutover
    lists = readme_queue_lists()
    tables = lists["step3"]
    assert len(tables) == 9
    assert lists["header"] == tables
    assert lists["note"] == lists["rows"] == tables - {"core.source_cutover"}
    assert lists["cutover"] == {"core.source_cutover"}
    assert readme.count("nine tables") >= 2 and "nine tables" in header
    assert "core.deal_offering_override" in tables and not tables & lists["demanding"]
    # the cells name tables only: a group or a function in a cell is not read as one
    assert "core.merge_cols" not in lists["demanding"] | lists["rows"] and all(
        t.startswith(("core.", "fin.")) for t in lists["demanding"]
    )
    # the condition for the eight tables, word for word in both (the old wording named column-level rights)
    condition = "does not hold table-level SELECT on summary.rebuild_queue"
    assert readme.count(condition) == 3 and condition in header
    for text in (readme, header):
        assert "holds only column-level rights" not in text
    assert "column-level SELECT on the columns of 0006 is not enough" in readme
    assert "column-level SELECT on the columns of 0006 is not enough" in header
    assert (
        "for the eight tables but core.source_cutover, INSERT on the columns of 0006 is enough"
        in header
    )
    assert (
        "Table-level SELECT with INSERT on the columns of 0006 is enough for these eight tables"
        in readme
    )
    # core.source_cutover is the exception, at every site: the row, the note, step 3, step 11 and the header
    assert (
        "a core.source_cutover writer needs queue unless it holds table-level SELECT and INSERT on the queue"
        in header
    )
    assert (
        "table-level SELECT with INSERT only on the columns its 0006 trigger wrote (scope, from_day, reason) is refused, and so is queue_xid"
        in header
    )
    assert (
        "a core.source_cutover writer needs queue unless it holds table-level SELECT and INSERT on summary.rebuild_queue, and queue_xid is "
        "not enough for it" in readme
    )
    assert (
        "the refresh inserts and reads source_identity_id of the queue, which the 0006 triggers of this table never touched"
        in readme
    )
    assert (
        "A writer needs queue (table-level SELECT and INSERT) unless it holds those already: table-level SELECT with "
        "INSERT only on the columns its 0006 trigger wrote (scope, from_day, reason) is refused, and so is queue_xid"
        in readme
    )
    assert "core.source_cutover excepted, that you give it instead of queue" in readme
    assert "core.source_cutover (the second note) is the exception" in readme
    assert (
        "-- group queue_xid: instead of queue for a writer of the eight tables of the first note that holds no "
        "table-level SELECT on the queue" in readme_raw
    )
    assert "(after 0008; not enough for core.source_cutover)" in readme_raw
    for text in (readme, header):
        assert "needs nothing new for the queue (audit_core, cutover_read" not in text
    assert "(see the note)" not in readme and "(see the second note)" in readme
    # the alternative after the upgrade: the statement, that it is after only, and that writes fail until it is made
    group = "GRANT SELECT (queued_xid) ON summary.rebuild_queue TO <role>;"
    assert f"{group}\n```" in readme_raw and "-- group queue_xid:" in readme_raw
    assert "queue_xid = SELECT (queued_xid) on summary.rebuild_queue" in header
    for text in (readme, header):
        assert "from the file's commit until it is made" in text
        assert "queue before the upgrade is the normal way" in text
    assert "the column does not exist before it" in readme
    assert "the column is new" in header
    assert (
        "for the writers of the eight tables of the first note (tested for each), not for core.source_cutover"
        in readme
    )
    # half state B and the SQL header: make queue_xid right away for the writers given it instead of queue
    assert (
        "make the cutover_new group right away, and the group queue_xid for the writers you give it instead of queue"
        in readme
    )
    assert (
        'make the "cutover_new" group right away, and the group "queue_xid" for the writers given it instead of "queue"'
        in sql_raw.replace("\n-- ", " ")
    )
    # merge_cols: a holder who sets origin merge makes a steward's override give way; and the reverse
    assert (
        "A holder who sets merge on a steward's parent override makes it give way: at the next Salesforce parent change of "
        "that customer the override is dropped" in readme
    )
    assert (
        "A holder who sets steward on a merge-origin override makes it stay: later Salesforce parent changes of that "
        "customer no longer drop it" in readme
    )
    # the 0006 triggers read less (they did not read nothing)
    assert (
        "the 0006 triggers read less of it (nothing on a delete, fewer columns on an insert or update)"
        in readme
    )
    assert (
        "0006's triggers read less of it (nothing on a delete, fewer columns on an insert or update)"
        in header
    )
    assert "triggers did not, and" not in readme and "triggers did not, and" not in header
    # the 42501 list: step 3, half state B and the header name the narrower rights, not "column-level rights only"
    for text in (readme, header):
        assert "writers with column-level rights only" not in text
        assert "column-level rights only: on summary.rebuild_queue" not in text
        assert "on summary.rebuild_queue are narrower than" in text
    assert (
        "so do the writers of the tables of the last sentence of this step whose rights on summary.rebuild_queue are "
        "narrower than that sentence says" in readme
    )
    assert (
        "by a writer whose rights on summary.rebuild_queue are narrower than that sentence says"
        in readme
    )
    assert (
        "by a writer whose rights on summary.rebuild_queue are narrower than stated below" in header
    )
    assert (
        "nor a core.source_cutover writer with table-level SELECT and INSERT on summary.rebuild_queue (cutover_read and cutover_new as listed)"
        in header
    )
    for text in (readme, header):
        assert "core.merge_customer() with column-level UPDATE on core.customer" in text
        assert "superseding cost entries with column-level SELECT" in text or (
            "superseding entries with column-level SELECT on fin.cost_entry" in text
        )


def test_0008_follows_0007() -> None:
    mod = _load_0008()
    assert (mod.revision, mod.down_revision) == ("0008", "0007")


def test_0009_runs_one_file_in_the_alembic_transaction_and_is_forward_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    spec = importlib.util.spec_from_file_location(
        "mig0009", REPO / "migrations" / "versions" / "0009_extensions.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert (mod.revision, mod.down_revision) == ("0009", "0008")
    script = ScriptDirectory.from_config(Config(str(REPO / "alembic.ini")))
    assert script.get_heads() == ["0010"]  # 0010 is the head now, on top of 0009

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
    assert len(statements) == 1  # one execute, one transaction: all or none
    code = re.sub(r"(?m)--.*$", "", statements[0])
    assert re.findall(r"(?i)CREATE EXTENSION IF NOT EXISTS (\w+)(?: SCHEMA (\w+))?;", code) == [
        ("timescaledb", "public"),
        ("vector", "public"),
        ("age", ""),  # its control file fixes ag_catalog
    ]
    assert _SESSION_STATE.search(code) is None
    assert not re.search(r"(?im)^\s*(BEGIN|COMMIT|ROLLBACK)\b", code)
    with pytest.raises(NotImplementedError, match="forward-fix only"):
        mod.downgrade()


def _queue_ticket_rebuild_body(sql: str) -> str:
    start = sql.index("CREATE OR REPLACE FUNCTION core.queue_ticket_rebuild()")
    return sql[start : sql.index("END $$;", start)]


def test_0010_replaces_the_ticket_trigger_with_0008s_body_but_one_condition() -> None:
    """The function is 0008's character for character except two scalar subqueries in j (is_open of the old and
    the new norm_status) and the first WHEN of the CASE that picks a status-only change's day: the cheap day (the
    earlier of today and the resolved/closed days) only when the counted state (open, or has a resolved/closed
    time) is the same before and after; otherwise the ticket's first day."""
    old = _queue_ticket_rebuild_body(
        (REPO / "migrations" / "sql" / "0008_schema_rev10.sql").read_text(encoding="utf-8")
    )
    new = _queue_ticket_rebuild_body(
        (REPO / "migrations" / "sql" / "0010_ticket_backlog_trigger.sql").read_text(
            encoding="utf-8"
        )
    )
    select_list = "n.resolved_at AS n_res, o.resolved_at AS o_res, n.closed_at AS n_clo, o.closed_at AS o_clo,\n"
    changed = "CASE WHEN j.status_only\n"
    assert old.count(select_list) == 1
    assert old.count(changed) == 1
    expected = old.replace(
        select_list,
        select_list  # noqa: S608
        + "             (SELECT s.is_open FROM core.norm_status s WHERE s.code = o.norm_status) AS o_open,\n"
        + "             (SELECT s.is_open FROM core.norm_status s WHERE s.code = n.norm_status) AS n_open,\n",
    ).replace(
        changed,
        "CASE WHEN j.status_only AND (j.o_open OR j.o_res IS NOT NULL OR j.o_clo IS NOT NULL)\n"
        "                                       = (j.n_open OR j.n_res IS NOT NULL OR j.n_clo IS NOT NULL)\n",
    )
    assert expected == new


def test_0010_runs_the_function_file_then_the_index_in_autocommit_with_no_session_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    spec = importlib.util.spec_from_file_location(
        "mig0010", REPO / "migrations" / "versions" / "0010_ticket_backlog_and_chain_index.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert (mod.revision, mod.down_revision) == ("0010", "0009")
    script = ScriptDirectory.from_config(Config(str(REPO / "alembic.ini")))
    assert script.get_heads() == ["0010"]

    log: list[str] = []

    class Cursor:
        def execute(self, sql: str) -> None:
            log.append("file:" + sql)

        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

    class Result:
        def first(self) -> tuple[int] | None:
            return None if "NOT i.indisvalid" in log[-1] else (1,)

    class Bind:
        connection = SimpleNamespace(driver_connection=SimpleNamespace(cursor=Cursor))

        def execute(self, statement: Any, params: Any = None) -> Result:
            log.append("query:" + str(statement))
            return Result()

    @contextmanager
    def autocommit() -> Iterator[None]:
        log.append("autocommit:begin")
        yield
        log.append("autocommit:end")

    monkeypatch.setattr(
        mod,
        "op",
        SimpleNamespace(
            get_bind=lambda: Bind(),
            get_context=lambda: SimpleNamespace(autocommit_block=autocommit),
            execute=lambda sql: log.append("op:" + sql),
        ),
    )
    mod.upgrade()
    kinds = [entry.split(":", 1)[0] for entry in log]
    assert kinds == ["file", "autocommit", "query", "op", "autocommit", "query"]
    assert "CREATE INDEX CONCURRENTLY IF NOT EXISTS ticket_chain_identity_idx" in log[3]
    assert "WHERE chain_depth > 0" in log[3]
    for entry in log[
        1:
    ]:  # the autocommit steps (the function file's own SET clauses are not session state)
        assert _SESSION_STATE.search(re.sub(r"(?m)--.*$", "", entry.split(":", 1)[1])) is None
    with pytest.raises(NotImplementedError, match="forward-fix only"):
        mod.downgrade()


def _readme_section(text: str, start: str, end: str) -> str:
    i = text.index(start)
    return text[i : text.index(end, i)]


def test_readme_0007_upgrade_command_stops_at_0007() -> None:
    """A bare ``cem db upgrade`` goes to head (0008) and skips 0008's runbook."""
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    section = _readme_section(
        readme, "- **0007 (reject dedupe): code first.", "#### Migration 0008"
    )
    assert "4. **Upgrade:** `uv run cem db upgrade 0007`" in section
    assert "go straight to 0007" in section
    assert "go straight to head" not in section


def test_readme_0008_runbook_needs_0007_and_upgrades_to_0008() -> None:
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    section = _readme_section(readme, "#### Migration 0008", "**What the CLI prints.**")
    before_steps = section[: section.index("**Runbook.**")]
    assert "SELECT version_num FROM alembic_version;" in before_steps
    assert "`0007`" in before_steps and "uv run cem db upgrade 0007" in before_steps
    assert "`uv run cem db upgrade 0008`" in section
    assert "`uv run cem db upgrade`." not in section


_BARE_UPGRADE = re.compile(r"(?:uv run )?cem db upgrade(?! +(?:0\d{3}|head)\b)(?![\w-])")


def test_readme_names_the_revision_wherever_a_bare_upgrade_could_cross_0007_or_0008() -> None:
    """A bare ``cem db upgrade`` runs to head: from below 0007 it would run 0007 and 0008 without their
    runbooks. The 0008 failure rows (database at 0007, so head is 0008) are the only place a bare re-run is right."""
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    parts = {
        "0003 bullets": _readme_section(
            readme, "- **0003 index step.**", "- **0007 (reject dedupe): code first."
        ),
        "0007 runbook": _readme_section(
            readme, "- **0007 (reject dedupe): code first.", "- **A hub whose baseline"
        ),
        "psql baseline": _readme_section(readme, "- **A hub whose baseline", "#### Migration 0008"),
        "0008 runbook": _readme_section(readme, "**Runbook.**", "**Locks and duration.**"),
        "0008 CLI intro": _readme_section(
            readme, "**What the CLI prints.**", "| Printed on stderr"
        ),
    }
    for name, text in parts.items():
        # the sentences that forbid the bare form or only describe it are the allowed mentions
        text = text.replace("(not a bare `cem db upgrade`:", "(not a bare form:")
        text = text.replace("A bare `cem db upgrade` here", "A bare form here")
        text = text.replace(
            "`cem db upgrade` will not rebuild it", "an upgrade will not rebuild it"
        )
        bare = [m.group(0) for m in _BARE_UPGRADE.finditer(text)]
        assert bare == [], (name, bare)
    assert "uv run cem db upgrade 0006" in parts["psql baseline"]
    assert "uv run cem db upgrade 0003" in parts["0003 bullets"]
    assert "run one upgrade at a time" in parts["0008 runbook"].lower()
    assert "see the 0007 runbook, step 4" in parts["0008 CLI intro"]
    assert "never cross them with a bare" in readme
