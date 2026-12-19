"""The grants of least-privilege writers: what the README documents is what is needed.

The needs are DERIVED, not sampled (``grant_analysis``): every relation and schema that a trigger of a writer's table reaches
through the functions it calls. Each must be a privilege of a documented README group of that writer or an explained
exclusion (``EXCLUDED``). The statements of ``grant_writers`` then run as roles that hold exactly the documented rights, on a
database at head: refused where the README says a group is needed, passing with it (once with the commit-time cut-over refresh
forced (``SET CONSTRAINTS ALL IMMEDIATE``) and once with a real COMMIT), and every documented privilege is shown to be needed.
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
from alembic import command
from sqlalchemy import create_engine, make_url, text

from tests.integration.conftest import alembic_config, throwaway_database
from tests.integration.grant_analysis import Catalog, all_needs, queue_tables
from tests.integration.grant_writers import (
    ID_KEYS,
    QMIN,
    README,
    SEED,
    SESSION,
    SIX_COLS,
    STEP2,
    Stmt,
    Writer,
    body_names,
    connect,
    helper_rows,
    names_of,
    privileges,
    readme_groups,
    readme_queue_lists,
    writers,
)

pytestmark = pytest.mark.integration

# ---- what the derived needs are compared with -------------------------------------------------------------------------
# (tables, names, reason): relations and schemas that the triggers of the tables name, that the writer does NOT need, with
# the reason. The tables are named one by one (``core.alert_20??`` for the partitions, which the clock makes): a pattern that
# also matches a table the reason does not cover would hide a later omission there. A line or a table that no longer matches
# anything fails the test.
_SERVICE_TABLES = "service tables written by CEM's own processes; the API's least-privilege grants are defined by the Database roles section"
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
            "core.code_map",
            "core.customer",
            "core.deal_offering_override",
            "core.identity_allocation",
            "core.identity_link",
            "core.identity_xref",
            "core.measure_definition",
            "core.product_map",
            "core.shared_key_rule",
            "core.sku",
            "core.sku_offering_map",
            "core.sla_policy",
            "core.source_cutover",
            "core.source_domain",
            "core.team_function",
            "core.unit_conversion",
        ),
        ("fin.audit_log", "schema fin"),
        "core.audit_row inserts into fin.audit_log only when TG_TABLE_SCHEMA = 'fin' (the writers of these tables, with "
        "audit_core, pass without USAGE on fin)",
    ),
    (
        ("fin.cost_entry", "fin.fx_rate", "fin.labor_rate", "fin.sold_line_price"),
        ("core.audit_log", "schema core"),
        "core.audit_row inserts into core.audit_log only for a table that is not in fin (writers cost_entry, "
        "fx_rate, labor_rate, sold_line_price pass without USAGE on core)",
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
        (
            "core.customer",
            "core.deal",
            "core.deal_offering_override",
            "core.identity_allocation",
            "core.identity_link",
            "core.measure_definition",
            "core.sku",
            "core.sku_offering_map",
            "core.source_cutover",
            "core.unit_conversion",
        ),
        ("core.deal",),
        "core.queue_rebuild names core.deal only in its branch for sold lines (the writers of these tables pass without it; "
        "core.sold_line needs it: group deal_read)",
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
        ("summary.day_state",),
        "core.queue_rebuild reads summary.day_state only in its branch for core.source_cutover (the writers of these tables "
        "pass without it; core.customer, core.identity_link and core.source_cutover reach it through the cut-over refresh and "
        "have it in cutover_read)",
    ),
    (
        ("landing.feed",),
        ("core.audit_log", "fin.audit_log", "schema core", "schema fin"),
        _SERVICE_TABLES,
    ),
    (
        ("landing.ingest_job",),
        ("landing.ingest_job", "landing.parity_run"),
        _SERVICE_TABLES,
    ),
    (
        ("landing.parity_run",),
        ("landing.ingest_job",),
        _SERVICE_TABLES,
    ),
    (
        ("core.identity_allocation",),
        ("core.identity_allocation",),
        "the share check (a deferred trigger) reads the allocations of the identity: a writer needs SELECT on the columns "
        "identity_allocation_id, source_identity_id, share, valid_from and valid_to of the table it writes (README, notes "
        "for roles with column-level rights; writers allocation_col and allocation_qcols hold exactly those)",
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
    """The names the README gives a writer: its groups, the rights on the tables it writes and the USAGE of its schemas
    (the grants text says a writer holds those; any other right in ``base`` is not documented and does not count). A right on
    the table it writes counts only when a README group names the table (a table-level right on it must not hide a read that
    a group is for: the update trigger of core.ticket reads core.ticket, and a role with column-level rights holds no such
    right). With ``own`` (the per-writer check of that read) it also counts when the writer holds table-level SELECT in its
    base rights: column-level rights on the table do not count."""
    groups = readme_groups()
    own_schemas = {f"schema {t.split('.')[0]}" for t in w.tables}
    names = {n for n in body_names(w.base) if n in own_schemas or n in w.tables} - {table}
    if own and any(
        priv == "SELECT" and obj == table
        for body in w.base
        for priv, obj in privileges(f"GRANT {body} TO <role>;")
    ):
        names.add(table)
    for group in w.groups:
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
    # every partition of core.alert, as the catalog has it (the migration makes them up to the current UTC year plus 2: the
    # years change with the clock), is written like the one the statements write
    for table in catalog.base_tables():
        if ALERT_PARTITION.fullmatch(table):
            by_table[table] = by_table["core.alert_2026"]
    return by_table


@contextmanager
def head_database() -> Iterator[str]:
    """A throwaway database migrated to head."""
    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "head")
        yield url


@pytest.fixture(scope="module")
def head_catalog() -> Catalog:
    """The catalog at head, read once."""
    with head_database() as url, connect(url) as conn:
        # a partition that the clock will make
        conn.execute("SELECT core.ensure_year_partitions('core.alert', 2029, 1)")  # type: ignore[arg-type]
        conn.commit()
        return Catalog.read(conn)


def test_every_need_of_a_writer_is_a_documented_privilege_or_an_explained_exclusion(
    head_catalog: Catalog,
) -> None:
    ws = writers(dict.fromkeys(ID_KEYS, 1))
    assert "core.alert_2029" in head_catalog.base_tables()
    by_table = _writer_tables(ws, head_catalog)
    # every table whose triggers reach something: a table nobody here writes must be explained by an exclusion
    needed = all_needs(head_catalog)
    used: set[tuple[str, tuple[str, ...]]] = set()
    missing: list[str] = []
    for table, names in sorted(needed.items()):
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
    assert missing == [], f"needs that no README group and no exclusion covers: {missing}"
    # The pooled check above lets one writer's group hide another's need. The read of a writer's OWN table is checked per
    # writer: every writer of a table whose triggers read it (core.ticket reads core.ticket) holds it by table-level SELECT
    # or a README group (ticket_read, ticket_read_cols), or the table has an exclusion for it.
    own: list[str] = []
    for table, names in sorted(needed.items()):
        if table not in names or any(table in e for _p, e, _r in _exclusions(table)):
            continue
        own += [
            f"{w.name} ({table})"
            for w in by_table.get(table, [])
            if table not in _documented(w, table, own=True)
        ]
    assert own == [], f"writers that read their own table and document no right to read it: {own}"
    stale = [(pattern, e[1]) for e in EXCLUDED for pattern in e[0] if (pattern, e[1]) not in used]
    assert stale == [], f"exclusions that match no need any more: {stale}"


# core.cutover_refresh_xact queues rebuild rows (its commit-time trigger runs the refresh) and core.cutover_refresh_request
# reaches the queue through the triggers of the table it writes, but nobody writes either but the triggers of the cut-over
# writers (see EXCLUDED): no writer of them exists to need the queue
TRIGGER_ONLY = {"core.cutover_refresh_xact", "core.cutover_refresh_request"}


def test_the_tables_that_queue_rebuild_rows_are_all_in_the_readme_lists_and_have_a_writer(
    head_catalog: Catalog,
) -> None:
    """Every trigger that queues a row reads the queue column queued_xid: a writer with column-level rights on the queue is
    refused. The set of tables is derived from the catalog (every trigger function that reaches an INSERT into the queue,
    through the functions it calls, not only core.queue_rebuild) and compared with the README: tables that demand the group
    queue outright are in the grants table; every other one is in the first note and in the rows marked "see the first note"
    or "see the second note" (core.source_cutover), and has a writer with column-level rights (``*_qcols``) in grant_writers."""
    # a partition is written as its parent: core.alert_2026 is core.alert
    derived = {re.sub(r"^(core\.alert)_\d{4}$", r"\1", t) for t in queue_tables(head_catalog)}
    assert derived >= TRIGGER_ONLY
    for table in TRIGGER_ONLY:
        assert any(table in tables and "*" in names for tables, names, _r in EXCLUDED), table
    listed = readme_queue_lists()
    outright = listed["demanding"]
    # the tables the rows are parsed for are real tables (a group name in a cell is not one)
    real = {re.sub(r"^(core\.alert)_\d{4}$", r"\1", t) for t in head_catalog.base_tables()}
    for name in ("rows", "cutover", "demanding"):
        assert listed[name] <= real, (name, sorted(listed[name] - real))
    column_level = derived - TRIGGER_ONLY - outright
    assert column_level, "no table with column-level queue rights found"
    # (a) every table is covered: by a row that demands queue outright, or by the first or second note
    assert derived - TRIGGER_ONLY <= outright | listed["rows"] | listed["cutover"], sorted(
        derived - TRIGGER_ONLY - outright - listed["rows"] - listed["cutover"]
    )
    # (b) the first note and its rows are the nine tables but core.source_cutover (its row says "see the second note")
    assert listed["cutover"] == {"core.source_cutover"}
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
    url: str  # at head, rows made, every role with its rights
    ws: list[Writer]
    roles: dict[str, dict[str, str]]  # writer -> {"bare", "full"} -> role name


@pytest.fixture(scope="module")
def world() -> Iterator[World]:
    tag = uuid.uuid4().hex[:6]
    created: list[str] = []
    try:
        with head_database() as url:
            with connect(url) as c:
                c.execute(SEED.read_text(encoding="utf-8"))  # type: ignore[arg-type]
            ids = helper_rows(url)
            ws = writers(ids)
            roles: dict[str, dict[str, str]] = {}
            with connect(url) as c:
                for w in ws:
                    roles[w.name] = {k: f"g_{w.name}_{k}_{tag}" for k in ("bare", "full")}
                    for role in roles[w.name].values():
                        c.execute(f'CREATE ROLE "{role}" NOLOGIN')  # type: ignore[arg-type]
                        created.append(role)
                c.commit()
            for w in ws:
                for kind, role in roles[w.name].items():
                    grant_bodies(url, role, w.base)
                    if kind == "full":
                        grant_groups(url, role, w.groups, step2=w.step2)
            yield World(url, ws, roles)
    finally:
        # the databases are gone: nothing depends on the roles any more
        with _admin_engine().connect() as conn:  # type: ignore[attr-defined]
            for role in created:
                conn.execute(text(f'DROP ROLE IF EXISTS "{role}"'))


def _code(err: psycopg.Error | None) -> str | None:
    return None if err is None else err.sqlstate


def test_a_writer_without_the_groups_is_refused_where_the_readme_says_so(world: World) -> None:
    for w in world.ws:
        if w.refused:
            continue  # refused even with the groups: test_a_source_cutover_writer_without_queue_is_refused
        for stmt in w.statements:
            bare = run_as(world.url, world.roles[w.name]["bare"], stmt)
            full = run_as(world.url, world.roles[w.name]["full"], stmt)
            assert full is None, (w.name, "full", stmt.sql, full)
            if not stmt.new:
                assert bare is None, (w.name, "no group needed", stmt.sql, bare)
            else:
                assert _code(bare) == "42501", (w.name, "bare", stmt.sql, bare)


def test_each_queue_column_of_a_qcols_writer_is_needed(world: World) -> None:
    """QMIN is the exact set of column rights on the queue of a ``*_qcols`` writer: with the group queue_xid (the column
    queued_xid) added, any one column removed makes some statement of the writer fail (the writers whose twin is refused, the
    cut-over, need more columns than QMIN lists and are left out)."""
    checked = 0
    for w in world.ws:
        if w.variant != "xid" or w.refused:
            continue
        sel, ins = QMIN[w.name.replace("_xid", "_qcols")]
        role = world.roles[w.name]["full"]
        for stmt in w.statements:
            assert run_as(world.url, role, stmt) is None, (w.name, stmt.sql)
        for priv, columns in (("SELECT", sel), ("INSERT", ins)):
            for column in columns:
                revoke = f'REVOKE {priv} ({column}) ON summary.rebuild_queue FROM "{role}"'
                refused = [
                    s.sql
                    for s in w.statements
                    if run_as(world.url, role, s, revoke=(revoke,)) is not None
                ]
                assert refused, f"{w.name}: {priv} ({column}) on the queue is not needed"
                checked += 1
    # the cut-over's QMIN entry only builds its variants (that writer holds the group queue): every other column is checked
    assert checked == sum(
        len(a) + len(b) for k, (a, b) in QMIN.items() if k != "source_cutover_qcols"
    )


def test_a_source_cutover_writer_without_queue_is_refused(world: World) -> None:
    """core.source_cutover is the exception to "queue_xid is enough": a cut-over edit runs the cut-over refresh at commit as
    the caller, and core.queue_identity_days inserts and reads source_identity_id of the queue. Neither table-level SELECT
    with INSERT on the columns of the queue nor queue_xid is enough (refused with 42501 on the statements that move windows,
    with every other group made); the same with SELECT and INSERT on source_identity_id, or the group queue (writer
    source_cutover_qcols), passes."""
    refused = [w for w in world.ws if w.refused]
    assert {w.name for w in refused} == {"source_cutover_xid", "source_cutover_tsel"}
    for w in refused:
        codes = {_code(run_as(world.url, world.roles[w.name]["full"], s)) for s in w.statements}
        assert "42501" in codes, (w.name, codes)
        assert codes <= {None, "42501"}, (w.name, codes)
    assert any(w.name == "source_cutover_tsel_sid" for w in world.ws)


def test_the_readme_group_ticket_read_cols_is_the_six_columns_and_the_status_lookup() -> None:
    assert (
        readme_groups()["ticket_read_cols"]
        == [
            f"GRANT SELECT ({SIX_COLS}) ON core.ticket TO <role>;",
            "GRANT SELECT ON core.norm_status TO <role>;",  # b0003: the update trigger reads the status lookup
        ]
    )
    assert "GRANT SELECT ON core.norm_status TO <role>;" in readme_groups()["ticket_read"]


def test_a_documented_ticket_writer_can_update_a_ticket_and_needs_norm_status_for_it(
    world: World,
) -> None:
    """b0003's trigger reads core.norm_status as the updating role, whatever the row (PostgreSQL checks the right at
    executor start), so even a bookkeeping UPDATE (source_url) needs it. The writer with the README groups queue and
    ticket_read_cols passes the UPDATEs at head; with SELECT on core.norm_status revoked it is refused with 42501."""
    w = next(w for w in world.ws if w.name == "ticket_six_cols")
    role = world.roles[w.name]["full"]
    updates = [s for s in w.statements if s.sql.startswith("UPDATE core.ticket SET source_url")]
    assert updates
    for s in updates:
        assert _code(run_as(world.url, role, s)) is None
        refused = run_as(
            world.url, role, s, revoke=(f'REVOKE SELECT ON core.norm_status FROM "{role}"',)
        )
        assert _code(refused) == "42501"


def test_each_of_the_six_columns_is_needed(world: World) -> None:
    """The README says that leaving out any one of the six columns of ticket_read_cols fails some statement: the writer that
    holds them (with the queue) is refused, for each column, with that column revoked."""
    w = next(w for w in world.ws if "ticket_read_cols" in w.groups)
    role = world.roles[w.name]["full"]
    for column in SIX_COLS.split(", "):
        refused = [
            s.sql
            for s in w.statements
            if _code(
                run_as(
                    world.url,
                    role,
                    s,
                    revoke=(f'REVOKE SELECT ({column}) ON core.ticket FROM "{role}"',),
                )
            )
            == "42501"
        ]
        assert refused, f"{column} is not needed by any statement"


def test_with_the_groups_a_real_commit_passes_and_without_them_is_refused(world: World) -> None:
    for w in world.ws:
        if w.refused:
            continue
        with clone_of(world.url) as copy:
            for stmt in w.statements:
                bare = run_as(copy, world.roles[w.name]["bare"], stmt, commit=True)
                if not stmt.new:
                    assert bare is None, (w.name, "bare commit", stmt.sql, bare)
                    continue
                assert _code(bare) == "42501", (w.name, "bare commit", stmt.sql, bare)
                full = run_as(copy, world.roles[w.name]["full"], stmt, commit=True)
                assert full is None, (w.name, "full commit", stmt.sql, full)


def test_every_documented_privilege_is_needed(world: World) -> None:
    unused: list[str] = []
    for w in world.ws:
        if w.refused:
            continue
        role = world.roles[w.name]["full"]
        held = {pair for body in w.base for pair in privileges(f"GRANT {body} TO <role>;")}
        groups = readme_groups()
        documented = [
            pair
            for group in w.groups
            for statement in groups[group]
            for pair in privileges(statement)
        ]
        if w.step2:
            documented += privileges(STEP2)
        for priv, obj in dict.fromkeys(documented):
            if (priv, obj) in held:
                continue  # the base rights already include it
            if f"{priv} ON {obj}" in w.keep:
                continue
            failed = [
                s.sql
                for s in w.statements
                if run_as(world.url, role, s, revoke=(revokes(role, priv, obj),)) is not None
            ]
            if not failed:
                unused.append(f"{w.name}: {priv} ON {obj}")
    assert unused == [], "documented privileges that no statement of the writer needs"


def test_the_readme_groups_are_exactly_the_ones_the_writers_use() -> None:
    used = {g for w in writers(dict.fromkeys(ID_KEYS, 1)) for g in w.groups}
    assert used == set(readme_groups())
    assert STEP2.removeprefix("GRANT ").removesuffix(" TO <role>;").replace(
        "<role>", ""
    ) in README.read_text(encoding="utf-8")
