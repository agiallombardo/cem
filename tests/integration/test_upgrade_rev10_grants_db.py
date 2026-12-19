"""Migration 0008 and the grants of least-privilege writers: what the README documents is what is needed.

The needs are DERIVED, not sampled (``grant_analysis``): every relation and schema that a trigger of a writer's table reaches
through the functions it calls, at 0007 and at head. What head adds must be a privilege of a documented README group of that
writer or an explained exclusion (``EXCLUDED``). The statements of ``grant_writers`` then run as roles that hold exactly the
documented rights: at 0007 with the base rights, at head without the new grants (refused where the README says so, passing
where it says "nothing new") and with them, once with the commit-time cut-over refresh forced
(``SET CONSTRAINTS ALL IMMEDIATE``) and once with a real COMMIT, and every documented privilege is shown to be needed.
The groups are read from the README, not copied here.
"""

# ruff: noqa: S608  (the statements are test constants with ids of rows the test itself made)
from __future__ import annotations

import fnmatch
import os
import re
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

import psycopg
import pytest
from sqlalchemy import create_engine, make_url, text

from tests.integration.conftest import throwaway_database
from tests.integration.grant_analysis import Catalog, new_needs, queue_tables
from tests.integration.grant_writers import (
    ID_KEYS,
    QMIN,
    SESSION,
    SIX_COLS,
    STEP2,
    Stmt,
    Writer,
    body_names,
    helper_rows,
    names_of,
    privileges,
    readme_groups,
    readme_queue_lists,
    writers,
)
from tests.integration.test_upgrade_rev10_db import (
    README,
    _readme_index_query,
    connect,
    seed_0007,
    upgrade,
)

pytestmark = pytest.mark.integration

# ---- what the derived needs are compared with -------------------------------------------------------------------------
# (tables, names, reason): relations and schemas that head's triggers of the tables name, that the writer does NOT need, with
# the reason. The tables are named one by one (``core.alert_20??`` for the partitions, which the clock makes): a pattern that
# also matches a table the reason does not cover would hide a later omission there. A line or a table that no longer matches
# anything fails the test.
EXCLUDED: list[tuple[tuple[str, ...], tuple[str, ...], str]] = [
    (
        ("core.alert_20??",),
        ("core.alert",),
        "the partition's trigger names core.alert only as the literal 'core.alert'::regclass, to list its columns; "
        "nothing reads the parent (writer alert_partition passes without any right on it)",
    ),
    (
        ("core.alert",),
        ("core.alert",),
        "core.queue_alert_rebuild names core.alert only as the literal 'core.alert'::regclass (core.row_compare_sql lists "
        "its columns from pg_attribute) and reads the transition tables, not the table (writers alert_col and "
        "alert_partition_col, with column-level rights and no SELECT on the columns they change, pass)",
    ),
    (
        ("core.ticket_sla_result",),
        ("core.ticket_sla_result",),
        "core.queue_ticket_sla_rebuild names core.ticket_sla_result only as the literal 'core.ticket_sla_result'::regclass "
        "and reads the transition tables (writer ticket_sla_result_col, with column-level rights, passes)",
    ),
    (
        (
            "core.assignee",
            "core.identity_xref",
            "core.measure_definition",
            "core.shared_key_rule",
            "core.sku",
            "core.sla_policy",
            "core.unit_conversion",
        ),
        ("fin.audit_log", "schema fin"),
        "core.audit_row inserts into fin.audit_log only when TG_TABLE_SCHEMA = 'fin' (the writers of these tables, with "
        "audit_core, pass without USAGE on fin)",
    ),
    (
        ("fin.fx_rate", "fin.sold_line_price"),
        ("core.audit_log", "schema core"),
        "core.audit_row inserts into core.audit_log only for a table that is not in fin (writers fx_rate, "
        "sold_line_price pass without USAGE on core)",
    ),
    (
        (
            "core.deal",
            "core.deal_offering_override",
            "core.identity_allocation",
            "core.measure_definition",
            "core.sku",
            "core.sku_offering_map",
            "core.sold_line",
            "core.unit_conversion",
        ),
        ("core.source_cutover",),
        "core.queue_rebuild names core.source_cutover only in its branch for TG_TABLE_NAME = 'source_cutover' (the writers of "
        "these tables pass without it; core.customer, core.identity_link and core.source_cutover reach it through the "
        "cut-over refresh and have it in cutover_read)",
    ),
    (
        ("core.cutover_refresh_request", "core.cutover_refresh_xact"),
        ("*",),
        "nobody writes it but the triggers of the cut-over writers: everything its triggers reach is in their groups",
    ),
    (
        ("summary.rebuild_queue",),
        ("*",),
        "written by the queue triggers and the jobs only (groups queue, job_purge, job_claim): its own guards reach "
        "nothing else",
    ),
]


def _documented(w: Writer, table: str, *, own: bool = False) -> set[str]:
    """The names a writer holds or the README gives it. A right on the table it writes counts only when a README group
    names the table (a table-level right of the base rights on it must not hide a read that 0006 did not make: the update
    trigger of core.ticket reads core.ticket, and a role with column-level rights holds no such right). With ``own`` (the
    per-writer check of that read) it also counts when the writer holds table-level SELECT in its base rights: column-level
    rights on the table do not count."""
    groups = readme_groups()
    names = body_names(w.base) - {table}
    if own and any(
        priv == "SELECT" and obj == table
        for body in w.base
        for priv, obj in privileges(f"GRANT {body} TO <role>;")
    ):
        names.add(table)
    for group in (*w.before, *w.after):
        names |= names_of(groups[group])
    if w.step2:
        names.add("core.customer")
    return names


ALERT_PARTITION = re.compile(r"core\.alert_\d{4}")


def _exclusions(table: str) -> list[tuple[str, tuple[str, ...], str]]:
    """The exclusions that name ``table``, as (the pattern that matched, names, reason)."""
    return [
        (pattern, names, reason)
        for tables, names, reason in EXCLUDED
        for pattern in tables
        if fnmatch.fnmatch(table, pattern)
    ]


def _writer_tables(ws: list[Writer], catalog: Catalog) -> dict[str, list[Writer]]:
    by_table: dict[str, list[Writer]] = {}
    for w in ws:
        for table in w.tables:
            by_table.setdefault(table, []).append(w)
    # every partition of core.alert, as the catalog has it (0001 makes them up to the current UTC year plus 2: the
    # years change with the clock), is written like the one the statements write
    for table in catalog.base_tables():
        if ALERT_PARTITION.fullmatch(table):
            by_table[table] = by_table["core.alert_2026"]
    return by_table


@pytest.fixture(scope="module")
def catalogs() -> tuple[Catalog, Catalog]:
    """The catalog at 0007 and at head, read once for the tests that compare them (or read head only)."""
    with throwaway_database() as url:
        upgrade(url, "0007")
        with connect(url) as conn:
            # a partition that the clock will make (utc year + 2 at 0007 is not enough on the next 1 January)
            conn.execute("SELECT core.ensure_year_partitions('core.alert', 2029, 1)")  # type: ignore[arg-type]
            conn.commit()
            old = Catalog.read(conn)
        upgrade(url, "head")
        with connect(url) as conn:
            head = Catalog.read(conn)
    return old, head


def test_every_new_need_of_a_writer_is_a_documented_privilege_or_an_explained_exclusion(
    catalogs: tuple[Catalog, Catalog],
) -> None:
    ws = writers(dict.fromkeys(ID_KEYS, 1))
    old, head = catalogs
    assert "core.alert_2029" in head.base_tables()
    by_table = _writer_tables(ws, head)
    new = new_needs(old, head)
    used: set[tuple[str, tuple[str, ...]]] = set()
    missing: list[str] = []
    for table, names in sorted(new.items()):
        documented: set[str] = set()
        for w in by_table.get(table, []):
            documented |= _documented(w, table)
        left = set(names) - documented
        for pattern, excluded, _reason in _exclusions(table):
            hit = left if excluded == ("*",) else left & set(excluded)
            if hit:
                used.add((pattern, excluded))
            left -= hit
        if left:
            missing.append(f"{table}: {sorted(left)}")
    assert missing == [], f"new needs that no README group and no exclusion covers: {missing}"
    # The pooled check above lets one writer's group hide another's need. The read of a writer's OWN table is checked per
    # writer: every writer of a table whose triggers read it (core.ticket reads core.ticket) holds it by table-level SELECT
    # or a README group (ticket_read, ticket_read_cols), or the table has an exclusion for it.
    own: list[str] = []
    for table, names in sorted(new.items()):
        if table not in names or any(table in e for _p, e, _r in _exclusions(table)):
            continue
        own += [
            f"{w.name} ({table})"
            for w in by_table.get(table, [])
            if table not in _documented(w, table, own=True)
        ]
    assert own == [], (
        f"writers that read their own table at head and document no right to read it: {own}"
    )
    stale = [(pattern, e[1]) for e in EXCLUDED for pattern in e[0] if (pattern, e[1]) not in used]
    assert stale == [], f"exclusions that match no new need any more: {stale}"
    # every table the analysis lists has a writer in this test or an exclusion line for all of it
    assert not [t for t in new if t not in by_table and not _exclusions(t)]


# core.cutover_refresh_xact queues rebuild rows (its commit-time trigger runs the refresh) and core.cutover_refresh_request
# reaches the queue through the triggers of the table it writes, but nobody writes either but the triggers of the cut-over
# writers (see EXCLUDED): no writer of them exists to need the queue
TRIGGER_ONLY = {"core.cutover_refresh_xact", "core.cutover_refresh_request"}


def test_the_tables_that_queue_rebuild_rows_are_all_in_the_readme_lists_and_have_a_writer(
    catalogs: tuple[Catalog, Catalog],
) -> None:
    """0008 reads the new column queued_xid of the rebuild queue for every trigger that queues a row: a writer with
    column-level rights on the queue (the columns of 0006) is refused where it passed. The set of tables is derived from
    the catalog at head (every trigger function that reaches an INSERT into the queue, through the functions it calls, not
    only core.queue_rebuild) and compared with the text: tables that demand the group queue outright are in the grants
    table; every other one is in the lists (runbook step 3, the first note, the SQL header) and in the rows marked "see
    the first note" or "see the second note" (core.source_cutover), and has a writer with column-level rights (``*_qcols``) in grant_writers."""
    _old, head = catalogs
    # a partition is written as its parent: core.alert_2026 is core.alert
    derived = {re.sub(r"^(core\.alert)_\d{4}$", r"\1", t) for t in queue_tables(head)}
    assert derived >= TRIGGER_ONLY
    for table in TRIGGER_ONLY:
        assert any(table in tables and "*" in names for tables, names, _r in EXCLUDED), table
    listed = readme_queue_lists()
    outright = listed["demanding"]
    # the tables the rows are parsed for are real tables (a group name in a cell is not one)
    real = {re.sub(r"^(core\.alert)_\d{4}$", r"\1", t) for t in head.base_tables()}
    for name in ("rows", "cutover", "demanding"):
        assert listed[name] <= real, (name, sorted(listed[name] - real))
    column_level = derived - TRIGGER_ONLY - outright
    assert column_level, "no table with column-level queue rights found"
    # (a) every table is covered: by a row that demands queue outright, or by the lists
    assert derived - TRIGGER_ONLY <= outright | listed["rows"] | listed["cutover"], sorted(
        derived - TRIGGER_ONLY - outright - listed["rows"] - listed["cutover"]
    )
    # (b) runbook step 3 and the SQL header list the nine tables; the first note and its rows are those but core.source_cutover
    # (its row says "see the second note"); together they are the derived set without the tables that demand queue outright
    assert listed["cutover"] == {"core.source_cutover"}
    for name in ("step3", "header"):
        assert listed[name] == column_level, (name, sorted(listed[name] ^ column_level))
    for name in ("note", "rows"):
        assert listed[name] == column_level - listed["cutover"], (name, sorted(listed[name]))
    # (c) every table has a writer with column-level rights on the queue
    ws = writers(dict.fromkeys(ID_KEYS, 1))
    unwritten = [
        t
        for t in sorted(column_level)
        if not any(w.name.endswith("_qcols") and t in w.tables for w in ws)
    ]
    assert unwritten == [], f"no *_qcols writer for: {unwritten}"


# ---- the writers, as roles --------------------------------------------------------------------------------------------


def _admin_engine() -> object:
    return create_engine(
        os.environ["CEM_TEST_DATABASE_URL"],
        isolation_level="AUTOCOMMIT",
        connect_args={"prepare_threshold": None},
    )


@contextmanager
def clone_of(source_url: str) -> Iterator[str]:
    """A copy of a database that nobody is connected to (CREATE DATABASE ... TEMPLATE); dropped afterwards."""
    engine = _admin_engine()
    name = f"cem_it_{uuid.uuid4().hex[:12]}_test"
    source = make_url(source_url).database
    with engine.connect() as conn:  # type: ignore[attr-defined]
        conn.execute(text(f'CREATE DATABASE "{name}" TEMPLATE "{source}"'))
    try:
        yield make_url(source_url).set(database=name).render_as_string(hide_password=False)
    finally:
        with engine.connect() as conn:  # type: ignore[attr-defined]
            conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        engine.dispose()  # type: ignore[attr-defined]


def run_as(
    url: str, role: str, stmt: Stmt, *, commit: bool = False, revoke: tuple[str, ...] = ()
) -> psycopg.Error | None:
    """One statement as ``role``: with the commit-time refresh forced and rolled back, or really committed.
    ``revoke``: REVOKE statements the admin makes first, in the same transaction (always rolled back)."""
    with connect(url) as c:
        try:
            c.execute(SESSION)  # type: ignore[arg-type]
            c.execute("SELECT set_config('cem.actor', 'g', true)")
            # prep runs before the revokes, and its plans are thrown away: PostgreSQL 18 caches the plans of SQL functions
            # for the session, and the role would reuse the admin's plan without its own USAGE on the schema being checked
            for sql in stmt.prep:
                c.execute(sql)  # type: ignore[arg-type]
            for sql in revoke:
                c.execute(sql)  # type: ignore[arg-type]
            c.execute("DISCARD PLANS")
            c.execute(f'SET LOCAL ROLE "{role}"')  # type: ignore[arg-type]
            c.execute(stmt.sql)  # type: ignore[arg-type]
            if commit and not revoke:
                c.commit()
            else:
                c.execute("SET CONSTRAINTS ALL IMMEDIATE")
            return None
        except psycopg.Error as exc:
            return exc
        finally:
            c.rollback()


def grant_bodies(url: str, role: str, bodies: list[str]) -> None:
    with connect(url) as c:
        for body in bodies:
            c.execute(f'GRANT {body} TO "{role}"')  # type: ignore[arg-type]
        c.commit()


def grant_groups(url: str, role: str, groups: list[str], *, step2: bool = False) -> None:
    table = readme_groups()
    with connect(url) as c:
        for group in groups:
            assert table[group], f"README has no group {group}"
            for statement in table[group]:
                c.execute(statement.replace("<role>", f'"{role}"'))  # type: ignore[arg-type]
        if step2:
            c.execute(STEP2.replace("<role>", f'"{role}"'))  # type: ignore[arg-type]
        c.commit()


def revokes(role: str, privilege: str, obj: str) -> str:
    kind = "" if obj.startswith("SCHEMA ") else "TABLE "
    return f'REVOKE {privilege} ON {kind}{obj} FROM "{role}"'


@dataclass
class World:
    url7: str  # at 0007, rows made, base rights and the before groups granted
    urlh: str  # at head, the after groups granted
    ws: list[Writer]
    roles: dict[str, dict[str, str]]  # writer -> {"bare", "pre", "short", "full"} -> role name


@pytest.fixture(scope="module")
def world() -> Iterator[World]:
    tag = uuid.uuid4().hex[:6]
    created: list[str] = []
    try:
        with throwaway_database() as url7:
            seed_0007(url7)
            ids = helper_rows(url7)
            ws = writers(ids)
            roles: dict[str, dict[str, str]] = {}
            with connect(url7) as c:
                for w in ws:
                    roles[w.name] = {
                        k: f"g_{w.name}_{k}_{tag}"
                        for k in ("bare", "pre", "full", *(("short",) if w.short else ()))
                    }
                    for role in roles[w.name].values():
                        c.execute(f'CREATE ROLE "{role}" NOLOGIN')  # type: ignore[arg-type]
                        created.append(role)
                c.commit()
            for w in ws:
                for kind, role in roles[w.name].items():
                    grant_bodies(url7, role, w.base)
                    if kind == "short":
                        grant_groups(url7, role, w.short or [], step2=w.step2)
                    elif kind != "bare":
                        grant_groups(url7, role, w.before, step2=w.step2)
            with clone_of(url7) as urlh:
                upgrade(urlh, "head")
                for w in ws:
                    grant_groups(urlh, roles[w.name]["full"], w.after)
                yield World(url7, urlh, ws, roles)
    finally:
        # the databases are gone: nothing depends on the roles any more
        with _admin_engine().connect() as conn:  # type: ignore[attr-defined]
            for role in created:
                conn.execute(text(f'DROP ROLE IF EXISTS "{role}"'))


def _code(err: psycopg.Error | None) -> str | None:
    return None if err is None else err.sqlstate


def test_at_0007_every_writer_passes_with_the_base_rights_only(world: World) -> None:
    for w in world.ws:
        if not w.at_0007 or w.variant:
            continue
        for stmt in w.statements:
            for kind in ("bare", "pre"):
                err = run_as(world.url7, world.roles[w.name][kind], stmt)
                assert err is None, (w.name, kind, stmt.sql, err)
        with clone_of(world.url7) as copy:  # and with a real COMMIT, one after the other
            for stmt in w.statements:
                err = run_as(copy, world.roles[w.name]["bare"], stmt, commit=True)
                assert err is None, (w.name, "commit", stmt.sql, err)


def test_at_0007_every_base_privilege_is_needed(world: World) -> None:
    unused: list[str] = []
    for w in world.ws:
        if not w.at_0007 or w.variant:
            continue
        role = world.roles[w.name]["bare"]
        for body in w.base:
            for priv, obj in privileges(f"GRANT {body} TO <role>;"):
                failed = [
                    s.sql
                    for s in w.statements
                    if run_as(world.url7, role, s, revoke=(revokes(role, priv, obj),)) is not None
                ]
                if not failed:
                    unused.append(f"{w.name}: {priv} ON {obj}")
    assert unused == []


def test_at_head_a_writer_without_the_new_grants_is_refused_where_the_readme_says_so(
    world: World,
) -> None:
    for w in world.ws:
        if w.refused:
            continue  # refused even with the groups: test_at_head_a_source_cutover_writer_without_queue_is_refused
        for stmt in w.statements:
            bare = run_as(world.urlh, world.roles[w.name]["bare"], stmt)
            pre = run_as(world.urlh, world.roles[w.name]["pre"], stmt)
            full = run_as(world.urlh, world.roles[w.name]["full"], stmt)
            assert full is None, (w.name, "full", stmt.sql, full)
            if not stmt.new:
                assert bare is None and pre is None, (w.name, "nothing new", stmt.sql, bare, pre)
            elif w.at_0007:
                assert _code(bare) == "42501", (w.name, "bare", stmt.sql, bare)
                # the groups made before the upgrade are not enough where the README names an `after` group
                if w.after:
                    assert _code(pre) == "42501", (w.name, "pre", stmt.sql, pre)
                else:
                    assert pre is None, (w.name, "pre", stmt.sql, pre)


def test_at_head_the_old_text_is_refused_for_chained_tickets_and_passes_for_unchained_ones(
    world: World,
) -> None:
    """Writers of core.ticket that held the queue only (what the README once said for inserts and deletes): a ticket in a
    migration chain makes the trigger read core.ticket, so they are refused with 42501, with the groups that the README
    names now they pass; an unchained ticket never reaches the read and passes either way (why a quick test hides it)."""
    shorts = [w for w in world.ws if w.short]
    assert {w.name for w in shorts} == {"ticket_col_del", "ticket_del_only", "ticket_col_ins_audit"}
    for w in shorts:
        for stmt in w.statements:
            short = run_as(world.urlh, world.roles[w.name]["short"], stmt)
            pre = run_as(world.urlh, world.roles[w.name]["pre"], stmt)
            assert pre is None, (w.name, "pre", stmt.sql, pre)
            if stmt.short_ok:
                assert short is None, (w.name, "short, unchained", stmt.sql, short)
            else:
                assert _code(short) == "42501", (w.name, "short", stmt.sql, short)


def test_at_0007_each_queue_column_of_a_qcols_writer_is_needed(world: World) -> None:
    """QMIN is the exact set of column rights on the queue that 0007 needed: with any one more column removed, some
    statement of the writer is refused at 0007 (so it is the same set that the README's table-level and queue_xid variants
    are measured against). The statements pass with the whole set (test_at_0007_every_writer_passes_with_the_base_rights_only)."""
    checked = 0
    for w in world.ws:
        if not w.name.endswith("_qcols"):
            continue
        sel, ins = QMIN[w.name]
        role = world.roles[w.name]["bare"]
        for priv, columns in (("SELECT", sel), ("INSERT", ins)):
            for column in columns:
                revoke = f'REVOKE {priv} ({column}) ON summary.rebuild_queue FROM "{role}"'
                refused = [
                    s.sql
                    for s in w.statements
                    if run_as(world.url7, role, s, revoke=(revoke,)) is not None
                ]
                assert refused, f"{w.name}: {priv} ({column}) on the queue is not needed at 0007"
                checked += 1
    assert checked == sum(len(a) + len(b) for a, b in QMIN.values())


def test_at_head_a_source_cutover_writer_without_queue_is_refused(world: World) -> None:
    """core.source_cutover is the exception to "nothing new" for the writers that hold the queue rights of 0006: a cut-over
    edit runs the cut-over refresh at commit as the caller, and core.queue_identity_days inserts and reads source_identity_id
    of the queue, which the 0006 path never touched. Neither table-level SELECT with INSERT on the columns of 0006 nor
    queue_xid is enough (refused with 42501 on the statements that move windows, with every other group made); the same with
    SELECT and INSERT on source_identity_id, or the group queue (writer source_cutover_qcols), passes."""
    refused = [w for w in world.ws if w.refused]
    assert {w.name for w in refused} == {"source_cutover_xid", "source_cutover_tsel"}
    for w in refused:
        codes = {_code(run_as(world.urlh, world.roles[w.name]["full"], s)) for s in w.statements}
        assert "42501" in codes, (w.name, codes)
        assert codes <= {None, "42501"}, (w.name, codes)
    assert any(w.name == "source_cutover_tsel_sid" for w in world.ws)


def test_the_readme_group_ticket_read_cols_is_the_six_columns() -> None:
    assert (
        readme_groups()["ticket_read_cols"]
        == [
            f"GRANT SELECT ({SIX_COLS}) ON core.ticket TO <role>;",
            "GRANT SELECT ON core.norm_status TO <role>;",  # 0010: the update trigger reads the status lookup
        ]
    )
    assert "GRANT SELECT ON core.norm_status TO <role>;" in readme_groups()["ticket_read"]


def test_at_head_a_documented_ticket_writer_can_update_a_ticket_and_needs_norm_status_for_it(
    world: World,
) -> None:
    """S6-1: 0010's trigger reads core.norm_status as the updating role, whatever the row (PostgreSQL checks the right at
    executor start), so even a bookkeeping UPDATE (source_url) needs it. The writer with the README groups queue and
    ticket_read_cols passes the UPDATEs at head; with SELECT on core.norm_status revoked it is refused with 42501."""
    w = next(w for w in world.ws if w.name == "ticket_six_cols")
    role = world.roles[w.name]["pre"]
    updates = [s for s in w.statements if s.sql.startswith("UPDATE core.ticket SET source_url")]
    assert updates
    for s in updates:
        assert _code(run_as(world.urlh, role, s)) is None
        assert (
            _code(
                run_as(
                    world.urlh,
                    role,
                    s,
                    revoke=(f'REVOKE SELECT ON core.norm_status FROM "{role}"',),
                )
            )
            == "42501"
        )


def test_at_head_each_of_the_six_columns_is_needed(world: World) -> None:
    """The README says that leaving out any one of the six columns of ticket_read_cols fails some statement: the writer that
    holds them (with the queue) is refused, for each column, with that column revoked."""
    w = next(w for w in world.ws if "ticket_read_cols" in w.before)
    role = world.roles[w.name]["pre"]
    for column in SIX_COLS.split(", "):
        refused = [
            s.sql
            for s in w.statements
            if _code(
                run_as(
                    world.urlh,
                    role,
                    s,
                    revoke=(f'REVOKE SELECT ({column}) ON core.ticket FROM "{role}"',),
                )
            )
            == "42501"
        ]
        assert refused, f"{column} is not needed by any statement"


def test_at_head_with_the_groups_a_real_commit_passes_and_without_them_is_refused(
    world: World,
) -> None:
    for w in world.ws:
        if w.refused:
            continue
        with clone_of(world.urlh) as copy:
            for stmt in w.statements:
                bare = run_as(copy, world.roles[w.name]["bare"], stmt, commit=True)
                if not stmt.new:
                    assert bare is None, (w.name, "bare commit", stmt.sql, bare)
                    continue
                if w.at_0007:
                    assert _code(bare) == "42501", (w.name, "bare commit", stmt.sql, bare)
                full = run_as(copy, world.roles[w.name]["full"], stmt, commit=True)
                assert full is None, (w.name, "full commit", stmt.sql, full)


def test_at_head_every_documented_privilege_is_needed(world: World) -> None:
    unused: list[str] = []
    for w in world.ws:
        if w.refused:
            continue
        role = world.roles[w.name]["full"]
        held = {pair for body in w.base for pair in privileges(f"GRANT {body} TO <role>;")}
        groups = readme_groups()
        documented = [
            pair
            for group in (*w.before, *w.after)
            for statement in groups[group]
            for pair in privileges(statement)
        ]
        if w.step2:
            documented += privileges(STEP2)
        for priv, obj in dict.fromkeys(documented):
            if (priv, obj) in held:
                continue  # the 0007 rights already include it: not new
            if f"{priv} ON {obj}" in w.keep:
                continue
            failed = [
                s.sql
                for s in w.statements
                if run_as(world.urlh, role, s, revoke=(revokes(role, priv, obj),)) is not None
            ]
            if not failed:
                unused.append(f"{w.name}: {priv} ON {obj}")
    assert unused == [], "documented privileges that no statement of the writer needs"


def test_the_readme_groups_are_exactly_the_ones_the_writers_use() -> None:
    used = {g for w in writers(dict.fromkeys(ID_KEYS, 1)) for g in (*w.before, *w.after)}
    assert used == set(readme_groups())
    assert STEP2.removeprefix("GRANT ").removesuffix(" TO <role>;").replace(
        "<role>", ""
    ) in README.read_text(encoding="utf-8")


# ---- the runbook's "list and keep" queries (step 4) and the statements of step 11 --------------------------------------

Q_OPTIONS = (
    "SELECT oid::regclass, reloptions FROM pg_class WHERE relkind = 'v' AND reloptions IS NOT NULL "
    "AND relnamespace IN (SELECT oid FROM pg_namespace WHERE nspname IN ('core', 'fin', 'landing', 'summary'));"
)
Q_ACLS = (
    "SELECT oid::regclass::text AS object, relacl::text AS acl FROM pg_class WHERE oid IN (SELECT to_regclass(n) "
    "FROM unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n) "
    "AND relacl IS NOT NULL UNION ALL SELECT oid::regprocedure::text, proacl::text FROM pg_proc "
    "WHERE oid = to_regprocedure('core.deal_quantity(text,numeric,numeric,numeric)') AND proacl IS NOT NULL;"
)
_THREE = (
    "unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n"
)
Q_VIEW_META = (
    "SELECT 'column grant' AS what, a.attrelid::regclass::text AS object, a.attname || ' ' || a.attacl::text AS value "
    f"FROM pg_attribute a WHERE a.attrelid IN (SELECT to_regclass(n) FROM {_THREE}) AND a.attacl IS NOT NULL "
    "UNION ALL SELECT 'comment', c.oid::regclass::text, obj_description(c.oid, 'pg_class') FROM pg_class c "
    f"WHERE c.oid IN (SELECT to_regclass(n) FROM {_THREE}) AND obj_description(c.oid, 'pg_class') IS NOT NULL "
    "UNION ALL SELECT 'column comment', a.attrelid::regclass::text, a.attname || ': ' || col_description(a.attrelid, a.attnum) "
    f"FROM pg_attribute a WHERE a.attrelid IN (SELECT to_regclass(n) FROM {_THREE}) AND a.attnum > 0 "
    "AND col_description(a.attrelid, a.attnum) IS NOT NULL "
    "UNION ALL SELECT 'trigger', t.tgrelid::regclass::text, pg_get_triggerdef(t.oid) FROM pg_trigger t "
    f"WHERE t.tgrelid IN (SELECT to_regclass(n) FROM {_THREE}) AND NOT t.tgisinternal "
    "UNION ALL SELECT 'rule', r.schemaname || '.' || r.tablename, r.definition FROM pg_rules r "
    "WHERE r.schemaname || '.' || r.tablename IN ('core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending') "
    "UNION ALL SELECT 'default', d.adrelid::regclass::text, a.attname || ' DEFAULT ' || pg_get_expr(d.adbin, d.adrelid) "
    "FROM pg_attrdef d JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum "
    f"WHERE d.adrelid IN (SELECT to_regclass(n) FROM {_THREE});"
)
Q_TRIGGERS = (
    "SELECT tgrelid::regclass, tgname, tgenabled FROM pg_trigger WHERE NOT tgisinternal AND tgenabled <> 'O' "
    "AND tgrelid IN (SELECT c.oid FROM pg_class c WHERE c.relnamespace IN (SELECT oid FROM pg_namespace "
    "WHERE nspname IN ('core', 'fin', 'landing', 'summary'))) ORDER BY 1, 2;"
)
README_DEPENDENTS = re.compile(
    r"`(SET search_path = pg_catalog, pg_temp; SET quote_all_identifiers = off; WITH dropped_rel.*?;)`"
)
DEAL_QUANTITY_6 = "core.deal_quantity(text,numeric,numeric,numeric,numeric,numeric)"


def test_the_step_4_queries_list_the_same_rows_with_quote_all_identifiers_on() -> None:
    """A database or role default of quote_all_identifiers = on quotes every name the catalog prints: a query that compares
    a printed schema name with 'core' finds nothing. The four queries compare oids, so they list the same rows (only the
    names are printed quoted)."""
    with throwaway_database() as url:
        seed_0007(url)
        with connect(url) as c:
            for sql in (
                "ALTER VIEW core.v_ticket_live SET (security_barrier = true)",
                "ALTER VIEW core.v_deal_review SET (security_invoker = true)",
                "ALTER TABLE core.ticket DISABLE TRIGGER ticket_rebuild_ins",
                "ALTER TABLE core.identity_link ENABLE REPLICA TRIGGER identity_link_rebuild",
                "GRANT SELECT ON core.v_deal_offering TO PUBLIC",
                "COMMENT ON VIEW core.v_deal_review IS 'the review'",
            ):
                c.execute(sql)  # type: ignore[arg-type]
            c.commit()

            def run(quote: str) -> dict[str, list[tuple[str, ...]]]:
                c.execute(f"SET quote_all_identifiers = {quote}")  # type: ignore[arg-type]
                got = {
                    name: [
                        tuple(str(v).replace('"', "") for v in r) for r in c.execute(q).fetchall()
                    ]  # type: ignore[arg-type]
                    for name, q in (
                        ("options", Q_OPTIONS),
                        ("acls", Q_ACLS),
                        ("meta", Q_VIEW_META),
                        ("triggers", Q_TRIGGERS),
                    )
                }
                c.rollback()
                return got

            off = run("off")
            on = run("on")
            # the pre-flight query as the README prints it (it pins search_path and quoting itself) finds nothing at 0007
            # under a database default of on, and so does the one for the seven indexes at head (it compares raw names)
            c.execute("SET quote_all_identifiers = on")  # type: ignore[arg-type]
            dependents = README_DEPENDENTS.search(README.read_text(encoding="utf-8"))
            assert dependents is not None
            cur = c.execute(dependents.group(1))  # type: ignore[arg-type]
            while cur.nextset():  # the two SETs come first, the query last
                pass
            assert cur.fetchall() == []
            c.rollback()
        upgrade(url)
        with connect(url) as c:
            seven = {}
            for quote in ("off", "on"):
                c.execute(f"SET quote_all_identifiers = {quote}")  # type: ignore[arg-type]
                seven[quote] = c.execute(_readme_index_query()).fetchall()  # type: ignore[arg-type]
            assert len(seven["off"]) == 7
            assert seven["on"] == seven["off"]
    assert sorted(r[0] for r in off["options"]) == ["core.v_deal_review", "core.v_ticket_live"]
    assert sorted(r[:2] for r in off["triggers"]) == [
        ("core.identity_link", "identity_link_rebuild"),
        ("core.ticket", "ticket_rebuild_ins"),
    ]
    assert off["acls"] and off["meta"]
    assert on == off


def test_the_runbook_queries_list_what_the_upgrade_resets_and_the_documented_statements_restore_it() -> (
    None
):
    text = README.read_text(encoding="utf-8")
    for query in (Q_OPTIONS, Q_ACLS, Q_VIEW_META, Q_TRIGGERS):
        assert query in text
    role = f"g_reader_{uuid.uuid4().hex[:6]}"
    with throwaway_database() as url:
        seed_0007(url)
        try:
            with connect(url) as c:
                c.execute(f'CREATE ROLE "{role}"')  # type: ignore[arg-type]
                for sql in (
                    "ALTER VIEW core.v_ticket_live SET (security_barrier = true)",
                    "ALTER VIEW core.v_deal_review SET (security_invoker = true)",
                    f'GRANT USAGE ON SCHEMA core, summary TO "{role}"',
                    f'GRANT SELECT ON core.v_deal_offering, summary.v_rebuild_pending TO "{role}"',
                    f'GRANT SELECT (deal_id) ON core.v_deal_review TO "{role}"',
                    "REVOKE EXECUTE ON FUNCTION core.deal_quantity(text,numeric,numeric,numeric) FROM PUBLIC",
                    "COMMENT ON VIEW core.v_deal_review IS 'the review'",
                    "COMMENT ON COLUMN core.v_deal_review.deal_id IS 'the deal'",
                    "CREATE FUNCTION public.op_ins() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
                    "CREATE TRIGGER op_instead INSTEAD OF INSERT ON summary.v_rebuild_pending "
                    "FOR EACH ROW EXECUTE FUNCTION public.op_ins()",
                    "CREATE RULE op_rule AS ON INSERT TO core.v_deal_offering DO INSTEAD NOTHING",
                    "ALTER VIEW core.v_deal_review ALTER COLUMN deal_id SET DEFAULT 0",
                    "ALTER TABLE core.ticket DISABLE TRIGGER ticket_rebuild_ins",
                    "ALTER TABLE core.identity_link ENABLE REPLICA TRIGGER identity_link_rebuild",
                ):
                    c.execute(sql)  # type: ignore[arg-type]
                c.commit()
                options = {(str(r[0]), str(r[1])) for r in c.execute(Q_OPTIONS).fetchall()}  # type: ignore[arg-type]
                acls = {r[0] for r in c.execute(Q_ACLS).fetchall()}  # type: ignore[arg-type]
                meta = sorted(c.execute(Q_VIEW_META).fetchall())  # type: ignore[arg-type]
                triggers = {(str(r[0]), r[1], r[2]) for r in c.execute(Q_TRIGGERS).fetchall()}  # type: ignore[arg-type]
            assert options == {
                ("core.v_ticket_live", "['security_barrier=true']"),
                ("core.v_deal_review", "['security_invoker=true']"),
            }
            assert acls == {
                "core.v_deal_offering",
                "summary.v_rebuild_pending",
                "core.deal_quantity(text,numeric,numeric,numeric)",
            }
            assert {m[0] for m in meta} == {
                "column grant",
                "comment",
                "column comment",
                "trigger",
                "rule",
                "default",
            }
            assert triggers == {
                ("core.ticket", "ticket_rebuild_ins", "D"),
                ("core.identity_link", "identity_link_rebuild", "R"),
            }
            upgrade(url)
            with connect(url) as c:
                # what the README says is lost is lost
                assert c.execute(Q_OPTIONS).fetchall() == []  # type: ignore[arg-type]
                assert c.execute(Q_ACLS).fetchall() == []  # type: ignore[arg-type]
                assert c.execute(Q_VIEW_META).fetchall() == []  # type: ignore[arg-type]
                assert c.execute(Q_TRIGGERS).fetchall() == []  # type: ignore[arg-type]
                assert c.execute(  # type: ignore[arg-type]
                    f"SELECT proacl FROM pg_proc WHERE oid = to_regprocedure('{DEAL_QUANTITY_6}')"
                ).fetchone() == (None,)
                # the statements of runbook step 11 put it all back: the saved rows are the source of the statements
                for sql in (
                    "ALTER VIEW core.v_ticket_live SET (security_barrier = true)",
                    "ALTER VIEW core.v_deal_review SET (security_invoker = true)",
                    f'GRANT SELECT ON core.v_deal_offering, summary.v_rebuild_pending TO "{role}"',
                    f'GRANT SELECT (deal_id) ON core.v_deal_review TO "{role}"',
                    f"REVOKE EXECUTE ON FUNCTION {DEAL_QUANTITY_6} FROM PUBLIC",
                    "COMMENT ON VIEW core.v_deal_review IS 'the review'",
                    "COMMENT ON COLUMN core.v_deal_review.deal_id IS 'the deal'",
                    next(m[2] for m in meta if m[0] == "trigger"),
                    next(m[2] for m in meta if m[0] == "rule"),
                    "ALTER VIEW core.v_deal_review ALTER COLUMN deal_id SET DEFAULT 0",
                    "ALTER TABLE core.ticket DISABLE TRIGGER ticket_rebuild_ins",
                    # a mode listed for identity_link_rebuild is set on the two triggers that replace it
                    "ALTER TABLE core.identity_link ENABLE REPLICA TRIGGER identity_link_rebuild_ins",
                    "ALTER TABLE core.identity_link ENABLE REPLICA TRIGGER identity_link_rebuild_upd",
                ):
                    c.execute(sql)  # type: ignore[arg-type]
                c.commit()
                assert {(str(r[0]), str(r[1])) for r in c.execute(Q_OPTIONS).fetchall()} == options  # type: ignore[arg-type]
                assert sorted(c.execute(Q_VIEW_META).fetchall()) == meta  # type: ignore[arg-type]
                assert {r[0] for r in c.execute(Q_ACLS).fetchall()} == {  # type: ignore[arg-type]
                    "core.v_deal_offering",
                    "summary.v_rebuild_pending",
                }
                assert c.execute(  # type: ignore[arg-type]
                    f"SELECT proacl IS NOT NULL AND NOT EXISTS (SELECT 1 FROM unnest(proacl) a WHERE a::text LIKE '=%') "
                    f"FROM pg_proc WHERE oid = to_regprocedure('{DEAL_QUANTITY_6}')"
                ).fetchone() == (True,)
                assert {(str(r[0]), r[1], r[2]) for r in c.execute(Q_TRIGGERS).fetchall()} == {  # type: ignore[arg-type]
                    ("core.ticket", "ticket_rebuild_ins", "D"),
                    ("core.identity_link", "identity_link_rebuild_ins", "R"),
                    ("core.identity_link", "identity_link_rebuild_upd", "R"),
                }
        finally:
            with connect(url) as c:
                if c.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
                    c.execute(f'DROP OWNED BY "{role}"')  # type: ignore[arg-type]
                    c.execute(f'DROP ROLE "{role}"')  # type: ignore[arg-type]
                c.commit()
