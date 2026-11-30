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

SQL = Path(REPO_ROOT) / "migrations" / "sql" / "0007_schema_rev10.sql"
VERSION_FILE = Path(REPO_ROOT) / "migrations" / "versions" / "0007_schema_rev10.py"
VIEW_LOCK = re.compile(r"(?m)^ALTER VIEW IF EXISTS ([\w.]+) RESET \(security_barrier\);$")
# Where the file stops taking locks and starts changing objects.
SQL_FILE_MARKER = "-- ---- summary.rebuild_queue: queued_xid"
# The views a reader of the API polls: the ones the file replaces or drops and creates again.
READ_VIEWS = (
    "core.v_ticket_effective",
    "core.v_alert_effective",
    "core.v_contract",
    "landing.v_feed_health",
    "core.v_deal_review",
)


def load_0007() -> ModuleType:
    spec = importlib.util.spec_from_file_location("mig0007_locks", VERSION_FILE)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def view_locks() -> list[str]:
    return VIEW_LOCK.findall(SQL.read_text(encoding="utf-8"))


@contextmanager
def db_0006() -> Iterator[str]:
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "0006")
        yield url


# What a reader of a view can lock at run time, as edges: view -> view it reads (pg_depend), view -> function
# it calls (pg_depend), function -> view and function -> function named in its body (PL/pgSQL and SQL bodies
# are not recorded in pg_depend: a name search stands in, which can only add edges).
_SCHEMAS = "('core', 'summary', 'landing', 'fin')"
_EDGES = """
SELECT r.ev_class::regclass::text, d.refobjid::regclass::text
FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
JOIN pg_class rc ON rc.oid = r.ev_class AND rc.relkind = 'v'
JOIN pg_class dc ON dc.oid = d.refobjid AND dc.relkind = 'v'
WHERE d.classid = 'pg_rewrite'::regclass AND d.refobjid <> r.ev_class
UNION ALL
SELECT r.ev_class::regclass::text, d.refobjid::regprocedure::text
FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
JOIN pg_class rc ON rc.oid = r.ev_class AND rc.relkind = 'v'
WHERE d.classid = 'pg_rewrite'::regclass AND d.refclassid = 'pg_proc'::regclass
  AND d.refobjid::regprocedure::text !~ '^(pg_catalog|information_schema)'
UNION ALL
SELECT p.oid::regprocedure::text, c.oid::regclass::text
FROM pg_proc p JOIN pg_class c ON c.relkind = 'v' AND c.relnamespace::regnamespace::text IN __SCHEMAS__
WHERE p.pronamespace::regnamespace::text IN __SCHEMAS__
  AND p.prolang IN (SELECT oid FROM pg_language WHERE lanname IN ('plpgsql', 'sql'))
  AND p.prosrc ~ ('\\m' || c.relname || '\\M')
UNION ALL
SELECT p.oid::regprocedure::text, q.oid::regprocedure::text
FROM pg_proc p JOIN pg_proc q ON q.pronamespace::regnamespace::text IN __SCHEMAS__ AND q.oid <> p.oid
WHERE p.pronamespace::regnamespace::text IN __SCHEMAS__
  AND p.prolang IN (SELECT oid FROM pg_language WHERE lanname IN ('plpgsql', 'sql'))
  AND p.prosrc ~ ('\\m' || q.proname || '\\s*\\(')
""".replace("__SCHEMAS__", _SCHEMAS)


def _check_order(url: str) -> int:
    """Every pair (reader view, view it can reach: directly, through other views or through functions) that is
    in the list has the reader first. Returns the number of such pairs."""
    order = view_locks()
    with connect(url) as conn:
        conn.execute("SET search_path = pg_catalog")
        edges: dict[str, set[str]] = {}
        for a, b in rows(conn, _EDGES):
            edges.setdefault(a, set()).add(b)
    pairs = set()
    for view in order:
        seen: set[str] = set()
        stack = [view]
        while stack:
            for nxt in edges.get(stack.pop(), ()):
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        pairs |= {(view, w) for w in seen if w in order and w != view}
    wrong = sorted((a, b) for a, b in pairs if order.index(a) > order.index(b))
    assert wrong == [], "readers must be locked before the views they read"
    return len(pairs)


def test_the_view_lock_order_follows_pg_depend_at_0006_and_at_head(clean_head_url: str) -> None:
    with db_0006() as url:
        at_0006 = _check_order(url)
    at_head = _check_order(clean_head_url)
    assert at_0006 >= 1 and at_head >= 10  # the check is not vacuous


@pytest.mark.parametrize("at", ["0006", "head"])
def test_the_view_lock_statements_lock_the_listed_views_and_nothing_else(
    at: str, clean_head_url: str
) -> None:
    """ACCESS EXCLUSIVE on the views only (no table, no recursion into what a view reads); at head, where
    v_cutover_identity is gone, the statements still run (IF EXISTS)."""
    statements = [f"ALTER VIEW IF EXISTS {v} RESET (security_barrier)" for v in view_locks()]

    def run(url: str) -> tuple[set[str], set[str]]:
        with connect(url) as conn:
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
        assert {kind for _name, kind in held} == {"v"}
        return {name for name, _kind in held}, existing

    if at == "head":
        held, existing = run(clean_head_url)
    else:
        with db_0006() as url:
            held, existing = run(url)
    assert held == set(view_locks()) & existing
    assert len(held) >= 20


def _wait_until(condition: Callable[[], bool], what: str, timeout: float = 15.0) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


def test_readers_of_the_replaced_views_wait_for_the_file_instead_of_deadlocking_with_it() -> None:
    """The file's session has taken its locks and is about to replace the views; five readers arrive now.
    Without the view locks each reader holds its view and waits for a table the file holds, and the file's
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
                            "AND query LIKE 'SELECT count(*) FROM %v_%'",
                        )
                        == len(READ_VIEWS)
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


def test_an_index_another_session_is_building_stops_the_wrapper_and_is_left_alone() -> None:
    """A build in flight under the index's name: the wrapper neither drops nor races it."""
    with seeded_0006() as url:
        # CREATE INDEX CONCURRENTLY waits for older snapshots before it finishes: an open repeatable-read
        # transaction holds it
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

        try:
            holder.execute("SELECT count(*) FROM summary.rebuild_queue")
            t = threading.Thread(target=build)
            t.start()
            with connect(url) as probe:
                probe.autocommit = True
                _wait_until(
                    lambda: one(probe, "SELECT count(*) FROM pg_stat_progress_create_index") == 1,
                    "the other session's build to show in pg_stat_progress_create_index",
                )
                with pytest.raises(CommandError, match="being built by another session"):
                    _call_build_index(url, "rebuild_queue_done_idx")
                # nobody dropped it: the build is still in flight
                assert one(probe, "SELECT count(*) FROM pg_stat_progress_create_index") == 1
            holder.rollback()
            t.join(60)
            assert failure == []
        finally:
            holder.rollback()
            holder.close()
            builder.close()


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
