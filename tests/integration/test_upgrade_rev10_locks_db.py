"""Migration 0007 under concurrency: readers of the replaced views, two upgrades at once, the final check, grants."""

from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import ModuleType
from typing import Any

import alembic.util
import psycopg
import pytest
from alembic import command
from alembic.util import CommandError
from sqlalchemy import make_url

from tests.integration.conftest import REPO_ROOT, alembic_config, throwaway_database
from tests.integration.rev10_catalog import compare, libpq_url, snapshot
from tests.integration.test_upgrade_rev10_db import (
    connect,
    one,
    revision_of,
    rows,
    seeded_0006,
    upgrade,
)

pytestmark = pytest.mark.integration

SQL = Path(REPO_ROOT) / "migrations" / "sql" / "0007_schema_rev10.sql"
VERSION_FILE = Path(REPO_ROOT) / "migrations" / "versions" / "0007_schema_rev10.py"
# A lock on a view that changes nothing and touches only that view: no option is reset, no recursion.
VIEW_LOCK = re.compile(r"(?m)^ALTER VIEW IF EXISTS ([\w.]+) ALTER COLUMN (\w+) DROP DEFAULT;$")
# Where the file stops taking locks and starts changing objects.
SQL_FILE_MARKER = "-- ---- summary.rebuild_queue: queued_xid"
# The views a reader of the API polls: replaced or dropped by the file, or reading what it locks.
READ_VIEWS = (
    "core.v_ticket_effective",
    "core.v_alert_effective",
    "core.v_contract",
    "landing.v_feed_health",
    "core.v_deal_review",
    "core.v_offboarding_gap",
    "core.v_identity_current",
    "core.v_unmatched_identity",
    "core.v_unmapped_sku",
    "landing.v_ingest_status",
)


def load_0007() -> ModuleType:
    spec = importlib.util.spec_from_file_location("mig0007_locks", VERSION_FILE)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _code() -> str:
    return re.sub(r"(?m)--[^\n]*$", "", SQL.read_text(encoding="utf-8"))


def view_locks() -> list[str]:
    return [view for view, _column in VIEW_LOCK.findall(SQL.read_text(encoding="utf-8"))]


def file_views() -> set[str]:
    """The views the file creates, replaces or drops."""
    return set(
        re.findall(r"(?i)(?:CREATE (?:OR REPLACE )?VIEW|DROP VIEW IF EXISTS) ([\w.]+)", _code())
    )


def exclusive_tables() -> set[str]:
    """The tables the file locks ACCESS EXCLUSIVE (a partitioned parent covers its partitions)."""
    out: set[str] = set()
    for tables, mode in re.findall(r"(?is)LOCK TABLE\s+(.*?)\s+IN\s+(.*?)\s+MODE\s*;", _code()):
        if mode.upper() == "ACCESS EXCLUSIVE":
            out |= {t.strip() for t in tables.split(",")}
    return out


@contextmanager
def db_0006() -> Iterator[str]:
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "0006")
        yield url


@pytest.fixture(scope="module")
def url_0006() -> Iterator[str]:
    with db_0006() as url:
        yield url


# What a reader of a view can lock at run time, as edges: view -> view or table it reads (pg_depend), view ->
# function it calls (pg_depend), function -> view / table / function named in its body (PL/pgSQL and SQL bodies
# are not recorded in pg_depend: a name search stands in, which can only add edges; a table is searched
# schema-qualified, the functions pin their search_path).
_SCHEMAS = "('core', 'summary', 'landing', 'fin')"
_EDGES = """
SELECT r.ev_class::regclass::text, d.refobjid::regclass::text
FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
JOIN pg_class rc ON rc.oid = r.ev_class AND rc.relkind = 'v'
JOIN pg_class dc ON dc.oid = d.refobjid AND dc.relkind IN ('v', 'r', 'p')
WHERE d.classid = 'pg_rewrite'::regclass AND d.refobjid <> r.ev_class
UNION
SELECT r.ev_class::regclass::text, d.refobjid::regprocedure::text
FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
JOIN pg_class rc ON rc.oid = r.ev_class AND rc.relkind = 'v'
WHERE d.classid = 'pg_rewrite'::regclass AND d.refclassid = 'pg_proc'::regclass
  AND d.refobjid::regprocedure::text !~ '^(pg_catalog|information_schema)'
UNION
SELECT p.oid::regprocedure::text, c.oid::regclass::text
FROM pg_proc p JOIN pg_class c ON c.relkind IN ('v', 'r', 'p') AND c.relnamespace::regnamespace::text IN __SCHEMAS__
WHERE p.pronamespace::regnamespace::text IN __SCHEMAS__
  AND p.prolang IN (SELECT oid FROM pg_language WHERE lanname IN ('plpgsql', 'sql'))
  AND p.prosrc ~ ('\\m' || CASE c.relkind WHEN 'v' THEN c.relname
                  ELSE c.relnamespace::regnamespace::text || '\\.' || c.relname END || '\\M')
UNION
SELECT p.oid::regprocedure::text, q.oid::regprocedure::text
FROM pg_proc p JOIN pg_proc q ON q.pronamespace::regnamespace::text IN __SCHEMAS__ AND q.oid <> p.oid
WHERE p.pronamespace::regnamespace::text IN __SCHEMAS__
  AND p.prolang IN (SELECT oid FROM pg_language WHERE lanname IN ('plpgsql', 'sql'))
  AND p.prosrc ~ ('\\m' || q.proname || '\\s*\\(')
""".replace("__SCHEMAS__", _SCHEMAS)
_HUB_VIEWS = f"""
SELECT c.oid::regclass::text FROM pg_class c
WHERE c.relkind = 'v' AND c.relnamespace::regnamespace::text IN {_SCHEMAS}
"""  # noqa: S608
_FIRST_COLUMNS = """
SELECT c.oid::regclass::text, a.attname::text FROM pg_class c
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE c.relkind = 'v' ORDER BY c.oid, a.attnum
"""


def view_closure(url: str) -> tuple[dict[str, set[str]], dict[str, list[str]]]:
    """For every hub view of the database: the hub views and the exclusively locked tables or file views it
    can reach (directly, through other views or through functions), and the view's columns."""
    with connect(url) as conn:
        conn.execute("SET search_path = pg_catalog")
        edges: dict[str, set[str]] = {}
        for a, b in rows(conn, _EDGES):
            edges.setdefault(a, set()).add(b)
        views = {r[0] for r in rows(conn, _HUB_VIEWS)}
        columns: dict[str, list[str]] = {}
        for view, column in rows(conn, _FIRST_COLUMNS):
            if view in views:
                columns.setdefault(view, []).append(column)
    reach: dict[str, set[str]] = {}
    for view in views:
        seen: set[str] = set()
        stack = [view]
        while stack:
            for nxt in edges.get(stack.pop(), ()):
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        reach[view] = seen
    return reach, columns


def required_views(reach: dict[str, set[str]]) -> set[str]:
    """Every hub view that is a view the file replaces, drops or creates, or that reaches one or a table the
    file locks ACCESS EXCLUSIVE: a reader of it can hold it while it waits for what the file holds."""
    wanted = file_views() | exclusive_tables()
    return {v for v, seen in reach.items() if v in wanted or seen & wanted}


def _check_order(url: str) -> tuple[set[str], int]:
    """The lock list holds every required view of the database, and in it every view comes before every view
    it can reach. Returns the required set and the number of such pairs."""
    reach, columns = view_closure(url)
    order = view_locks()
    required = required_views(reach)
    assert required <= set(order)
    pairs = {(v, w) for v in required for w in reach[v] if w in set(order) and w != v}
    wrong = sorted((a, b) for a, b in pairs if order.index(a) > order.index(b))
    assert wrong == [], "readers must be locked before the views they read"
    for view, column in VIEW_LOCK.findall(SQL.read_text(encoding="utf-8")):
        if view in columns:
            assert column in columns[view], f"{view} has no column {column} here"
    return required, len(pairs)


def test_the_view_lock_list_is_every_hub_view_reaching_a_file_view_or_a_locked_table(
    clean_head_url: str, url_0006: str
) -> None:
    """Starting from ALL hub views, at 0006 and at head: the list equals the union of what is required in
    either, every view comes before the views it reads, and every ALTER names a column that exists."""
    required_0006, pairs_0006 = _check_order(url_0006)
    required_head, pairs_head = _check_order(clean_head_url)
    assert set(view_locks()) == required_0006 | required_head
    assert len(view_locks()) == len(set(view_locks()))
    assert file_views() <= set(view_locks())
    assert pairs_0006 >= 10 and pairs_head >= 10  # the check is not vacuous
    assert {"core.v_offboarding_gap", "core.v_identity_current", "core.v_unmatched_identity"} <= (
        required_0006
    )
    assert {"landing.v_ingest_status", "core.v_customer_tree"}.isdisjoint(required_0006)


@pytest.mark.parametrize("at", ["0006", "head"])
def test_the_view_lock_statements_lock_the_listed_views_and_nothing_else(
    at: str, clean_head_url: str, url_0006: str
) -> None:
    """ACCESS EXCLUSIVE on the views only (no table, no recursion into what a view reads); at head, where
    v_cutover_identity is gone, and at 0006, where the new views are not there yet, the statements still run
    (IF EXISTS); a view option is not touched."""
    statements = [
        f"ALTER VIEW IF EXISTS {v} ALTER COLUMN {c} DROP DEFAULT"
        for v, c in VIEW_LOCK.findall(SQL.read_text(encoding="utf-8"))
    ]

    def run(url: str) -> tuple[set[str], set[str], list[tuple[Any, ...]]]:
        with connect(url) as conn:
            options = rows(
                conn,
                "SELECT oid::regclass::text, reloptions::text FROM pg_class WHERE relkind = 'v'",
            )
            for statement in statements:
                conn.execute(statement)  # type: ignore[arg-type]
            held = rows(
                conn,
                "SELECT c.oid::regclass::text, c.relkind::text FROM pg_locks l JOIN pg_class c ON c.oid = l.relation "
                "WHERE l.pid = pg_backend_pid() AND l.mode = 'AccessExclusiveLock'",
            )
            conn.rollback()
            existing = {
                r[0]
                for r in rows(
                    conn,
                    "SELECT n.nspname || '.' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE c.relkind = 'v'",
                )
            }
            assert options == rows(
                conn,
                "SELECT oid::regclass::text, reloptions::text FROM pg_class WHERE relkind = 'v'",
            )
        assert {kind for _name, kind in held} == {"v"}
        return {name for name, _kind in held}, existing, options

    held, existing, _options = run(clean_head_url if at == "head" else url_0006)
    assert held == set(view_locks()) & existing
    assert len(held) >= 40


def _wait_until(condition: Callable[[], bool], what: str, timeout: float = 15.0) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


def test_readers_of_the_replaced_views_wait_for_the_file_instead_of_deadlocking_with_it() -> None:
    """The file's session has taken its locks and is about to replace the views; five readers arrive now.
    Ten readers, one of them (v_ingest_status) on a view that needs no lock. Without the view locks each reader holds its view and waits for a table the file holds, and the file's
    DROP VIEW waits for the reader: a deadlock. With them the readers queue on the first view, in the file's
    own order, and everything completes."""
    text_ = SQL.read_text(encoding="utf-8")
    assert text_.count(SQL_FILE_MARKER) == 1
    head, rest = text_.split(SQL_FILE_MARKER)
    rest = SQL_FILE_MARKER + rest
    errors: list[BaseException] = []
    counts: dict[str, int] = {}
    with seeded_0006() as url:
        file_conn = connect(url)
        try:
            file_conn.execute(head)  # type: ignore[arg-type]  # SET LOCALs, the view locks, the table locks

            def read(view: str) -> None:
                try:
                    with connect(url) as conn:
                        conn.autocommit = True
                        counts[view] = int(one(conn, f"SELECT count(*) FROM {view}"))  # noqa: S608
                except BaseException as exc:
                    errors.append(exc)

            blocked_views = [v for v in READ_VIEWS if v != "landing.v_ingest_status"]
            threads = [threading.Thread(target=read, args=(v,)) for v in READ_VIEWS]
            for t in threads:
                t.start()
            with connect(url) as probe:
                probe.autocommit = True
                _wait_until(
                    lambda: (
                        one(
                            probe,
                            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                            "AND datname = current_database() AND query LIKE 'SELECT count(*) FROM %v_%'",
                        )
                        == len(blocked_views)  # v_ingest_status reads nothing the file locks
                    ),
                    "the readers to be waiting on the file's locks",
                )
            file_conn.execute(rest)  # type: ignore[arg-type]  # the views are replaced and dropped now
            file_conn.commit()
            for t in threads:
                t.join(30)
        finally:
            file_conn.close()
        assert errors == []
        assert set(counts) == set(READ_VIEWS)


def _lock_statements() -> list[str]:
    """The statements of the file up to where it stops taking locks, comments removed."""
    first_change = "ALTER TABLE summary.rebuild_queue ADD COLUMN IF NOT EXISTS queued_xid"
    assert _code().count(first_change) == 1
    head = _code().split(first_change)[0]
    statements = [part.strip() + ";" for part in head.split(";") if part.strip()]
    assert statements[0] == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;"
    return statements


def _arrival_round(url: str, statements: list[str], at: int, view: str) -> None:
    """The file runs statements[:at], a reader of `view` arrives, then the file runs the rest of its lock block.
    The reader ends (or waits behind the file) and nobody deadlocks."""
    file_conn = connect(url)
    reader = connect(url)
    reader.autocommit = True
    errors: list[BaseException] = []
    done = threading.Event()
    try:
        reader_pid = reader.info.backend_pid
        for statement in statements[:at]:
            file_conn.execute(statement)  # type: ignore[arg-type]

        def read() -> None:
            try:
                reader.execute(f"SELECT count(*) FROM {view}").fetchall()  # type: ignore[arg-type]  # noqa: S608
            except BaseException as exc:
                errors.append(exc)
            finally:
                done.set()

        thread = threading.Thread(target=read)
        thread.start()
        with connect(url) as probe:
            probe.autocommit = True
            # the reader has finished, or it holds what it took and waits behind the file's locks
            _wait_until(
                lambda: (
                    done.is_set()
                    or one(
                        probe,
                        f"SELECT count(*) FROM pg_stat_activity WHERE pid = {reader_pid} AND wait_event_type = 'Lock'",  # noqa: S608
                    )
                    == 1
                ),
                f"the reader of {view} to end or to wait",
            )
        for statement in statements[at:]:
            file_conn.execute(statement)  # type: ignore[arg-type]
        file_conn.rollback()  # the file's locks go: a waiting reader runs on
        thread.join(30)
        assert errors == [], f"a reader of {view} arriving before statement {at}: {errors}"
    finally:
        file_conn.close()
        reader.close()


@pytest.mark.parametrize("at_head", [False, True], ids=["0006", "head"])
def test_a_reader_of_any_required_view_arriving_at_any_point_of_the_lock_block_never_deadlocks(
    at_head: bool, clean_head_url: str, url_0006: str
) -> None:
    """Deterministic: the file's session runs a prefix of its lock block, a reader of one view arrives, the file
    runs the rest. For every view that is required (so the lock list is complete and ordered, not just a list of
    the views the file replaces): the reader arrives before that view's own lock statement (where a wrong order
    makes it hold the view while it waits for one the file holds), in the middle of the view block, and after the
    whole view block."""
    url = clean_head_url if at_head else url_0006
    statements = _lock_statements()
    view_at = {
        m.group(1): i
        for i, statement in enumerate(statements)
        if (m := re.match(r"ALTER VIEW IF EXISTS ([\w.]+) ", statement))
    }
    required = required_views(view_closure(url)[0])
    middle = len(view_at) // 2 + min(view_at.values())
    after_views = max(view_at.values()) + 1
    assert required <= set(view_at)
    for view in sorted(required):
        for at in sorted({view_at[view], middle, after_views}):
            _arrival_round(url, statements, at, view)


def test_readers_polling_the_views_during_the_upgrade_get_no_deadlock_and_the_upgrade_passes(
    clean_head_url: str,
) -> None:
    stop = threading.Event()
    errors: list[str] = []
    polls = {"n": 0}

    with seeded_0006() as url:

        def poll(view: str) -> None:
            with connect(url) as conn:
                conn.autocommit = True
                while not stop.is_set():
                    try:
                        conn.execute(f"SELECT count(*) FROM {view}").fetchall()  # type: ignore[arg-type]  # noqa: S608
                        polls["n"] += 1
                    except psycopg.Error as exc:
                        errors.append(f"{view}: {type(exc).__name__} {exc.sqlstate}")
                        return

        threads = [threading.Thread(target=poll, args=(v,)) for v in READ_VIEWS for _ in range(2)]
        for t in threads:
            t.start()
        try:
            time.sleep(0.3)
            upgrade(url)
            time.sleep(0.3)
        finally:
            stop.set()
            for t in threads:
                t.join(30)
        assert errors == []
        assert polls["n"] > 20
        assert revision_of(url) == "0007"
        assert compare(snapshot(libpq_url(clean_head_url)), snapshot(libpq_url(url))) == []


# ---- overlapping upgrades and the final check -----------------------------------------------------

_UPGRADE_SCRIPT = (
    "import sys; from alembic import command; from tests.integration.conftest import alembic_config; "
    "command.upgrade(alembic_config(sys.argv[1]), 'head')"
)


def indexes_complete(url: str) -> list[str]:
    """What the wrapper's final check demands, read independently: problems, or [] when complete."""
    mod = load_0007()
    problems: list[str] = []
    with connect(url) as conn:
        conn.execute("SET search_path = pg_catalog")
        for spec in (mod.UNIQUE_INDEX, *mod._INDEXES):  # type: ignore[attr-defined]
            row = conn.execute(
                "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid) FROM pg_index i "
                "JOIN pg_class c ON c.oid = i.indexrelid "
                "WHERE c.relname = %s AND c.relnamespace = %s::regnamespace",
                (spec.name, spec.schema),
            ).fetchone()
            if row is None or not row[0] or row[1] != spec.indexdef:
                problems.append(spec.name)
        if one(conn, "SELECT to_regclass('summary.rebuild_queue_ticket_day_idx') IS NOT NULL"):
            problems.append("rebuild_queue_ticket_day_idx")
        bad = rows(conn, "SELECT conname FROM pg_constraint WHERE NOT convalidated")
        problems += [r[0] for r in bad]
    return problems


@pytest.mark.parametrize("round_", range(4))
def test_two_upgrades_started_at_once_never_leave_a_stamped_database_without_its_indexes(
    round_: int, clean_head_url: str
) -> None:
    with seeded_0006() as url:
        procs = [
            subprocess.Popen(  # noqa: S603
                [sys.executable, "-c", _UPGRADE_SCRIPT, url],
                cwd=REPO_ROOT,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for _ in range(2)
        ]
        outcomes = [(*p.communicate(timeout=240), p.returncode) for p in procs]
        version = revision_of(url)
        if version == "0007":
            assert indexes_complete(url) == [], outcomes
        else:
            assert any(code != 0 for _o, _e, code in outcomes)
            upgrade(url)  # a re-run repairs whatever the failed one left
            assert revision_of(url) == "0007"
        assert indexes_complete(url) == []
        assert compare(snapshot(libpq_url(clean_head_url)), snapshot(libpq_url(url))) == []


def _call_build_index(url: str, name: str) -> None:
    """Run the wrapper's _build_index for `name` on an Alembic-like autocommit connection."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from sqlalchemy import create_engine

    mod = load_0007()
    engine = create_engine(url, connect_args={"prepare_threshold": None})
    try:
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.exec_driver_sql(
                "SET lock_timeout = '3s'"
            )  # a regression fails here instead of hanging
            ctx = MigrationContext.configure(conn)
            mod.op = Operations(ctx)  # type: ignore[attr-defined]
            spec = next(s for s in (mod.UNIQUE_INDEX, *mod._INDEXES) if s.name == name)  # type: ignore[attr-defined]
            mod._build_index(spec)  # type: ignore[attr-defined]
    finally:
        engine.dispose()


# builds of THIS index in THIS database (the server may run other builds)
_BUILD_PROBE = (
    "SELECT count(*) FROM pg_stat_progress_create_index WHERE datid = "
    "(SELECT oid FROM pg_database WHERE datname = current_database()) "
    "AND index_relid = to_regclass('summary.rebuild_queue_done_idx')"
)


@contextmanager
def _foreign_build(url: str) -> Iterator[None]:
    """Another session is building rebuild_queue_done_idx (CREATE INDEX CONCURRENTLY waits for older snapshots
    before it finishes: an open repeatable-read transaction holds it). Yields while the build is in flight."""
    holder = connect(url)
    holder.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    builder = connect(url)
    builder.autocommit = True
    failure: list[BaseException] = []

    def build() -> None:
        try:
            builder.execute(
                "CREATE INDEX CONCURRENTLY rebuild_queue_done_idx ON summary.rebuild_queue (rebuild_id)"
            )
        except BaseException as exc:
            failure.append(exc)

    t = threading.Thread(target=build)
    try:
        holder.execute("SELECT count(*) FROM summary.rebuild_queue")
        t.start()
        with connect(url) as probe:
            probe.autocommit = True
            _wait_until(
                lambda: one(probe, _BUILD_PROBE) == 1,
                "the other session's build to show in pg_stat_progress_create_index",
            )
            yield
            # nobody dropped it: the build is still in flight
            assert one(probe, _BUILD_PROBE) == 1
        holder.rollback()
    finally:
        holder.rollback()
        if t.is_alive() or t.ident is not None:
            t.join(60)
        holder.close()
        builder.close()
    assert failure == []


def test_an_index_another_session_is_building_stops_the_wrapper_and_is_left_alone() -> None:
    """A build in flight under the index's name: the wrapper neither drops nor races it."""
    with (
        seeded_0006() as url,
        _foreign_build(url),
        pytest.raises(CommandError, match="being built by another session"),
    ):
        _call_build_index(url, "rebuild_queue_done_idx")


def test_an_index_another_login_role_is_building_is_left_alone_too() -> None:
    """A role that is not a member of the builder's role sees the build with index_relid NULL
    (pg_stat_progress_create_index hides it): the invalid index plus such a row in this database is a build."""
    role = f"rev10_owner_{uuid.uuid4().hex[:8]}"
    with seeded_0006() as url:
        with connect(url) as conn:
            conn.execute(f'CREATE ROLE "{role}" LOGIN')  # type: ignore[arg-type]
            conn.execute(f'ALTER TABLE summary.rebuild_queue OWNER TO "{role}"')  # type: ignore[arg-type]
            conn.execute(f'GRANT USAGE ON SCHEMA summary, core TO "{role}"')  # type: ignore[arg-type]
            conn.commit()
        role_url = make_url(url).set(username=role).render_as_string(hide_password=False)
        try:
            with _foreign_build(url):
                with connect(role_url) as as_role:
                    # the premise: this role sees the other role's build, but not its index
                    assert (
                        one(
                            as_role,
                            "SELECT count(*) FROM pg_stat_progress_create_index WHERE index_relid IS NULL "
                            "AND datid = (SELECT oid FROM pg_database WHERE datname = current_database())",
                        )
                        == 1
                    )
                with pytest.raises(CommandError, match="being built by another session"):
                    _call_build_index(role_url, "rebuild_queue_done_idx")
        finally:
            with connect(url) as conn:
                conn.execute(f'REASSIGN OWNED BY "{role}" TO CURRENT_USER')  # type: ignore[arg-type]
                conn.execute(f'DROP OWNED BY "{role}"')  # type: ignore[arg-type]
                conn.execute(f'DROP ROLE "{role}"')  # type: ignore[arg-type]
                conn.commit()


def test_a_database_default_search_path_neither_rebuilds_an_index_nor_fails_the_final_check(
    clean_head_url: str,
) -> None:
    """pg_get_indexdef spells core.sf_id18 without its schema for a caller that has core on its search_path:
    the build step must still see the index as the draft's (not drop it and build it again), and the final check
    pins search_path and compares exactly."""
    with seeded_0006() as url:
        with connect(url) as admin:
            admin.autocommit = True
            admin.execute(
                f'ALTER DATABASE "{one(admin, "SELECT current_database()")}" '  # type: ignore[arg-type]
                "SET search_path = core, summary, landing, public"
            )
        upgrade(url)
        assert revision_of(url) == "0007"
        with connect(url) as conn:
            before = one(conn, "SELECT 'core.source_identity_sfkey_idx'::regclass::oid::int")
            assert "core.sf_id18" not in one(
                conn, "SELECT pg_get_indexdef('core.source_identity_sfkey_idx'::regclass)"
            )  # the premise: this caller sees it unqualified
        command.stamp(alembic_config(url), "0006")
        upgrade(url)
        assert revision_of(url) == "0007"
        with connect(url) as conn:
            assert (
                one(conn, "SELECT 'core.source_identity_sfkey_idx'::regclass::oid::int") == before
            )
        assert compare(snapshot(libpq_url(clean_head_url)), snapshot(libpq_url(url))) == []


def test_a_same_named_index_with_another_definition_is_replaced(clean_head_url: str) -> None:
    with seeded_0006() as url:
        with connect(url) as conn:
            conn.autocommit = True
            # not unique; and another column list
            conn.execute(
                "CREATE INDEX identity_link_open_proposal_uq ON core.identity_link (source_identity_id)"
            )
            conn.execute(
                "CREATE INDEX rebuild_queue_scope_day_idx ON summary.rebuild_queue (rebuild_id)"
            )
        upgrade(url)
        assert revision_of(url) == "0007"
        assert indexes_complete(url) == []
        assert compare(snapshot(libpq_url(clean_head_url)), snapshot(libpq_url(url))) == []


@pytest.fixture
def verify_hook(monkeypatch: pytest.MonkeyPatch) -> Callable[[Callable[[], None]], None]:
    """Run `hook()` right before the wrapper's final check (after every index and VALIDATE step)."""
    original = alembic.util.load_python_file
    hooks: list[Callable[[], None]] = []

    def load(dir_: str, filename: str) -> Any:
        module = original(dir_, filename)
        if filename.startswith("0007_"):
            real = module._verify

            def verify() -> None:
                for hook in hooks:
                    hook()
                real()

            module._verify = verify
        return module

    monkeypatch.setattr(alembic.util, "load_python_file", load)
    return hooks.append


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        (
            "DROP INDEX summary.rebuild_queue_done_idx",
            "index summary.rebuild_queue_done_idx is missing",
        ),
        (
            "DROP INDEX core.identity_link_open_proposal_uq",
            "index core.identity_link_open_proposal_uq is missing",
        ),
        (
            "ALTER TABLE core.ticket DROP CONSTRAINT ticket_source_url_check; "
            "ALTER TABLE core.ticket ADD CONSTRAINT ticket_source_url_check "
            "CHECK (source_url IS NULL OR source_url ~* '^https?://') NOT VALID",
            "constraint core.ticket.ticket_source_url_check is not validated",
        ),
        (
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'summary.rebuild_queue_done_idx'::regclass",
            "index summary.rebuild_queue_done_idx is not valid",
        ),
        (
            "ALTER TABLE core.ticket DROP CONSTRAINT ticket_source_url_check",
            "constraint core.ticket.ticket_source_url_check is missing",
        ),
        (
            "DROP INDEX summary.rebuild_queue_customer_idx; "
            "CREATE INDEX rebuild_queue_customer_idx ON summary.rebuild_queue (customer_id)",
            "index summary.rebuild_queue_customer_idx has another definition",
        ),
    ],
)
def test_the_final_check_keeps_the_version_at_0006_and_a_rerun_repairs(
    sql: str,
    message: str,
    verify_hook: Callable[[Callable[[], None]], None],
    clean_head_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with seeded_0006() as url:

        def hook() -> None:
            with connect(url) as other:
                other.autocommit = True
                other.execute(sql)  # type: ignore[arg-type]

        verify_hook(hook)
        with pytest.raises(CommandError, match="0007 is not complete") as caught:
            upgrade(url)
        assert message in str(caught.value)
        assert revision_of(url) == "0006"
        monkeypatch.undo()
        upgrade(url)
        assert revision_of(url) == "0007"
        assert indexes_complete(url) == []
        assert compare(snapshot(libpq_url(clean_head_url)), snapshot(libpq_url(url))) == []


# ---- grants ---------------------------------------------------------------------------------------


def test_only_the_three_recreated_views_lose_a_read_grant() -> None:
    role = f"rev10_reader_{uuid.uuid4().hex[:8]}"
    listing = (
        "SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname IN ('core', 'fin', 'landing', 'summary') AND c.relkind IN ('r', 'p', 'v')"
    )
    with seeded_0006() as url:
        with connect(url) as conn:
            conn.execute(f'CREATE ROLE "{role}"')  # type: ignore[arg-type]
            for schema in ("core", "fin", "landing", "summary"):
                conn.execute(f'GRANT USAGE ON SCHEMA {schema} TO "{role}"')  # type: ignore[arg-type]
                conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO "{role}"')  # type: ignore[arg-type]
            conn.commit()
            before = {r[0] for r in rows(conn, listing)}
        try:
            upgrade(url)
            with connect(url) as conn:
                after = {r[0] for r in rows(conn, listing)}
                lost = {
                    r[0]
                    for r in conn.execute(
                        listing + " AND NOT has_table_privilege(%s, c.oid, 'SELECT')",  # type: ignore[operator]
                        (role,),
                    ).fetchall()
                }
        finally:
            with connect(url) as conn:
                conn.execute(f'DROP OWNED BY "{role}"')  # type: ignore[arg-type]
                conn.execute(f'DROP ROLE "{role}"')  # type: ignore[arg-type]
                conn.commit()
    assert before - after == {"core.v_cutover_identity"}
    # relations that exist at 0006 and at head keep their grant, except the three views created again;
    # relations new in 0007 have none, which is the README's "re-run the grants"
    assert (lost & before) == {
        "core.v_deal_offering",
        "core.v_deal_review",
        "summary.v_rebuild_pending",
    }
