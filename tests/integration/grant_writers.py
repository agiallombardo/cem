"""The least-privilege writers of the hub and the statements they run, for the grants tests (README "Grants").

A ``Writer`` is a role that writes some tables (and nothing else): ``base`` is what it holds besides the README groups (the
schema USAGE, the rights on its own table, ...) and ``groups`` the README groups ("Grants") the README gives it. Every statement says
whether it needs a group (``new``) or passes with the ``base`` rights alone. The rows the statements point at are made by
``helper_rows`` on a database at head.
"""

# ruff: noqa: S608  (the statements are test constants with ids of rows the test itself made)
from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import psycopg

from tests.integration.rev10_catalog import libpq_url

README = Path(__file__).resolve().parents[2] / "README.md"
SEED = Path(__file__).with_name("grants_seed.sql")
SESSION = "SET LOCAL timezone = 'UTC'; SET LOCAL datestyle = 'ISO, MDY'"
STEP2 = "GRANT UPDATE (created_at) ON core.customer TO <role>;"
# the README's least-privilege alternative to ticket_read: the columns the triggers read of core.ticket
SIX_COLS = "ticket_id, migrated_from_ticket_id, chain_root_ticket_id, chain_depth, opened_at, source_identity_id"


# the group ticket_read(_cols) carries SELECT on core.norm_status for the writers that UPDATE tickets (the update trigger reads it);
# a writer that only inserts or deletes holds it through the same group and does not need it
NORM_STATUS_KEEP = {
    "SELECT ON core.norm_status": "b0003 reads core.norm_status in the update trigger only; this writer does not update"
}


def connect(url: str) -> psycopg.Connection[Any]:
    return psycopg.connect(libpq_url(url))


def one(conn: psycopg.Connection[Any], sql: str) -> Any:
    row = conn.execute(sql).fetchone()  # type: ignore[arg-type]
    assert row is not None
    return row[0]


@dataclass(frozen=True)
class Stmt:
    sql: str
    new: bool = True  # needs a README group (False: passes with the writer's ``base`` rights alone)
    no_group: bool = (
        False  # touches no row: passes whatever the writer holds (the statement trigger only)
    )
    prep: tuple[
        str, ...
    ] = ()  # run as the admin, in the same transaction, right before the statement


@dataclass
class Writer:
    name: str
    tables: tuple[
        str, ...
    ]  # the tables the statements write (the derived needs are accounted per table)
    statements: list[Stmt]
    base: list[
        str
    ]  # GRANT bodies besides the groups: "USAGE ON SCHEMA core", "SELECT, INSERT ON core.ticket"
    groups: list[str] = field(default_factory=list)  # the README groups the writer holds
    step2: bool = False  # the README's GRANT UPDATE (created_at) ON core.customer
    keep: dict[str, str] = field(
        default_factory=dict
    )  # "<priv> ON <object>" -> why revoking it changes no statement
    variant: str = ""  # "xid" or "tsel": another way to hold the queue rights of a ``*_qcols`` twin (the twin runs the tests of its columns)
    refused: bool = False  # refused with every group (the README says it needs ``queue``)


# ---- the README ------------------------------------------------------------------------------------------------


def readme_groups() -> dict[str, list[str]]:
    """The GRANT statements of the README's "Grants" code block, by group (`-- group <name>` comment lines)."""
    groups: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in README.read_text(encoding="utf-8").splitlines():
        header = re.match(r"-- group (\w+)", line)
        if header:
            current = groups.setdefault(header.group(1), [])
        elif current is not None and line.startswith("GRANT "):
            current.append(line)
        elif current is not None and not line.startswith("--"):
            current = None
    return groups


def privileges(statement: str) -> list[tuple[str, str]]:
    """GRANT <privs> ON [SCHEMA] <objects> TO <role>;  ->  [(privilege, 'object' or 'SCHEMA name'), ...]."""
    match = re.fullmatch(r"GRANT (.+?) ON (SCHEMA )?(.+?) TO <role>;", statement)
    assert match, statement
    privs = [p.strip() for p in re.split(r",\s*(?![^(]*\))", match.group(1))]
    objects = [o.strip() for o in match.group(3).split(",")]
    kind = "SCHEMA " if match.group(2) else ""
    return [(p, f"{kind}{o}") for o in objects for p in privs]


def names_of(statements: list[str]) -> set[str]:
    """The relations and 'schema <s>' names the GRANT statements mention (what the derived needs are compared with)."""
    out: set[str] = set()
    for statement in statements:
        for _priv, obj in privileges(statement):
            out.add(f"schema {obj[7:]}" if obj.startswith("SCHEMA ") else obj)
    return out


def body_names(bodies: list[str]) -> set[str]:
    out: set[str] = set()
    for body in bodies:
        obj = body.split(" ON ", 1)[1]
        out.add(f"schema {obj[7:]}" if obj.startswith("SCHEMA ") else obj)
    return out


_TABLE_LIST = re.compile(r"`[^`]+`(?:(?:, | and |, and )`[^`]+`)*")


def _tables_of(cell: str) -> set[str]:
    """The tables a README cell names in its leading list of backticked names: ``core.a``, ``b`` (a bare name takes the
    schema before it). Only that list counts, not what the rest of the cell says (a group such as ``merge_cols``, a function)."""
    lead = _TABLE_LIST.match(cell)
    out: set[str] = set()
    schema = ""
    for token in re.findall(r"`([^`]+)`", lead.group(0) if lead else ""):
        if re.fullmatch(r"(core|fin)\.[a-z_]+", token):
            schema = token.split(".")[0]
            out.add(token)
        elif schema and re.fullmatch(r"[a-z_]+", token):
            out.add(f"{schema}.{token}")
    return out


def readme_queue_lists() -> dict[str, set[str]]:
    """What the README says about the writers whose rights on summary.rebuild_queue may be narrower, parsed from it:

    ``note``: the list of the first note under the grants table (the eight tables without core.source_cutover);
    ``rows``: the tables of the grants-table rows that say "(see the first note)"; ``cutover``: those of the row that says
    "(see the second note)"; ``demanding``: the tables of the rows that demand the group ``queue`` outright."""
    readme = README.read_text(encoding="utf-8")
    note = re.search(r'The rows marked "see the first note" \((.*?)\)', readme, re.S)
    assert note, "the first note is missing from the README"
    rows: set[str] = set()
    cutover: set[str] = set()
    demanding: set[str] = set()
    table = readme.split("| Writer of | Groups |")[1].split("\n\n")[0]
    for line in table.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) != 2:
            continue
        if "(see the first note)" in cells[1]:
            rows |= _tables_of(cells[0])
        elif "(see the second note)" in cells[1]:
            cutover |= _tables_of(cells[0])
        elif "`queue`" in cells[1]:
            demanding |= _tables_of(cells[0])
    return {
        "note": set(re.findall(r"`(core\.\w+)`", note.group(1))),
        "rows": rows,
        "cutover": cutover,
        "demanding": demanding,
    }


# ---- the rows the statements point at ---------------------------------------------------------------------------


def helper_rows(url: str) -> dict[str, int]:
    """Rows the statements point at, made as the admin and committed on a database at head."""
    with connect(url) as c:
        c.execute(SESSION)  # type: ignore[arg-type]
        c.execute("SELECT set_config('cem.actor', 'g', true)")
        c.execute("INSERT INTO core.team (code, name) VALUES ('g_team', 'G'), ('g_team2', 'G2')")
        c.execute(
            "INSERT INTO core.customer (display_name) VALUES ('G A'), ('G B'), ('G C'), ('G D')"
        )
        # a customer under another one: merging the parent into the child puts the survivor below the duplicate
        c.execute(
            "UPDATE core.customer SET source_parent_customer_id = (SELECT customer_id FROM core.customer WHERE display_name = 'G C') "
            "WHERE display_name = 'G D'"
        )
        # a customer with an identity, so that merging it into Child Co changes cut-over windows
        c.execute(
            "INSERT INTO core.source_identity (source_system_id, entity_kind, source_key, source_name) "
            "SELECT source_system_id, 'account', 'A4', 'Acct four' FROM core.source_system WHERE code = 's_crm'"
        )
        c.execute(
            "INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, link_status, "
            "decided_by, valid_from) SELECT i.source_identity_id, c.customer_id, 'manual', 1, 'confirmed', 'g', '2025-01-01' "
            "FROM core.source_identity i, core.customer c WHERE i.source_key = 'A4' AND c.display_name = 'G A'"
        )
        c.execute(
            "INSERT INTO core.sla_policy (source_system_id, name, metric, target_seconds) "
            "SELECT source_system_id, 'g seed pol', 'time_to_resolve', 3600 FROM core.source_system WHERE code = 's_new'"
        )
        c.execute(
            "INSERT INTO core.ticket_sla_result (ticket_id, sla_policy_id, elapsed_seconds, met) "
            "SELECT t.ticket_id, p.sla_policy_id, 10, true FROM core.ticket t, core.sla_policy p "
            "WHERE t.source_key = 'T-300' AND p.name = 'g seed pol'"
        )
        c.execute(
            "INSERT INTO core.assignee (source_system_id, source_key, team_id) "
            "SELECT s.source_system_id, 'g-seed', t.team_id FROM core.source_system s, core.team t "
            "WHERE s.code = 's_new' AND t.code = 'g_team'"
        )
        c.execute(
            "INSERT INTO core.ticket (source_system_id, source_key, opened_at) "
            "SELECT source_system_id, 'G-DEL', '2026-05-07' FROM core.source_system WHERE code = 's_new'"
        )
        # migration chains for the writers with column-level rights: a ticket in a chain makes the triggers read
        # core.ticket (an unchained one does not): roots in s_old, hops in s_new (the hop to delete, a chain to delete whole,
        # two roots that later tickets continue)
        c.execute(
            "INSERT INTO core.ticket (source_system_id, source_key, opened_at) "
            "SELECT source_system_id, k, '2026-04-01' FROM core.source_system, "
            "unnest(ARRAY['G-RA', 'G-RB', 'G-RC', 'G-RD']) k WHERE code = 's_old'"
        )
        c.execute(
            "INSERT INTO core.ticket (source_system_id, source_key, opened_at, source_identity_id, migrated_from_ticket_id) "
            "SELECT n.source_system_id, 'G-H' || right(r.source_key, 1), '2026-04-02', i.source_identity_id, r.ticket_id "
            "FROM core.source_system n, core.ticket r, core.source_identity i "
            "WHERE n.code = 's_new' AND r.source_key IN ('G-RA', 'G-RB') "
            "AND i.source_system_id = n.source_system_id AND i.source_key = 'A1'"
        )
        c.execute(
            "INSERT INTO core.alert (received_at, source_system_id, source_key) "
            "SELECT d, source_system_id, k FROM core.source_system, "
            "(VALUES ('2026-06-03'::timestamptz, 'G-ALDEL'), ('2026-06-04'::timestamptz, 'G-ALDEL2')) v(d, k) "
            "WHERE code = 's_new'"
        )
        c.execute(
            "INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, unit_code) "
            "SELECT d.deal_id, d.source_system_id, 'L-G2', k.sku_id, 1, 'endpoint' FROM core.deal d, core.sku k "
            "WHERE d.source_key = 'D-1' AND k.sku_code = 'SKU-1'"
        )
        # an allocation and a sku -> offering map row for the column-level writers below to change and delete
        c.execute(
            "INSERT INTO core.identity_allocation (source_identity_id, customer_id, share, valid_from, decided_by) "
            "SELECT i.source_identity_id, c.customer_id, 0.4, '2026-01-01', 'g' "
            "FROM core.source_identity i, core.customer c WHERE i.source_key = 'A1' AND c.display_name = 'Child Co'"
        )
        c.execute(
            "INSERT INTO core.sku_offering_map (sku_id, offering_id, quantity_rule, decided_by) "
            "SELECT k.sku_id, min(o.offering_id), 'inherit', 'g' FROM core.sku k, core.offering o "
            "WHERE k.sku_code = 'SKU-1' GROUP BY k.sku_id"
        )
        # overrides of a deal's offerings for the writers below to change, delete and add (the primary key is deal + offering:
        # two more offerings, one row on the seeded offering to change, one on g_off2 to delete, g_off3 to insert)
        c.execute(
            "INSERT INTO core.offering (product_family_id, code, name) "
            "SELECT min(product_family_id), v, 'G' FROM core.product_family, (VALUES ('g_off2'), ('g_off3')) x(v) GROUP BY v"
        )
        c.execute(
            "INSERT INTO core.deal_offering_override (deal_id, offering_id, mode, decided_by) "
            "SELECT d.deal_id, o.offering_id, 'sum', 'g' FROM core.deal d, core.offering o "
            "WHERE d.source_key = 'D-1' AND o.code IN ('off', 'g_off2')"
        )
        # cut-over rows to change, for everyone and for one customer (Child Co), on pairs the seed does not use:
        # (s_crm -> s_new) rows to re-point and delete, (s_old -> s_new) a ticket row of one customer
        c.execute(
            "INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, customer_id, "
            "cutover_at, decided_by) "
            "SELECT l.source_system_id, n.source_system_id, v.entity, c.customer_id, v.at::timestamptz, 'g' "
            "FROM (VALUES ('s_old', 's_new', 'ticket', true, '2026-03-10'), "
            "('s_crm', 's_new', 'alert', false, '2026-02-15'), ('s_crm', 's_new', 'alert', true, '2026-02-16'), "
            "('s_old', 's_crm', 'ticket', false, '2026-02-17'), ('s_old', 's_crm', 'alert', true, '2026-02-18')) "
            "v(legacy, successor, entity, scoped, at) "
            "JOIN core.source_system l ON l.code = v.legacy JOIN core.source_system n ON n.code = v.successor "
            "LEFT JOIN core.customer c ON v.scoped AND c.display_name = 'Child Co'"
        )
        c.commit()

        def q(sql: str) -> int:
            return int(one(c, sql))

        def cut(legacy: str, successor: str, entity: str, scoped: bool) -> int:
            return q(
                "SELECT source_cutover_id FROM core.source_cutover s "
                f"WHERE s.legacy_source_system_id = (SELECT source_system_id FROM core.source_system WHERE code = '{legacy}') "
                f"AND s.successor_source_system_id = (SELECT source_system_id FROM core.source_system WHERE code = '{successor}') "
                f"AND s.entity = '{entity}' AND s.customer_id IS {'NOT ' if scoped else ''}NULL"
            )

        sid = "SELECT source_system_id FROM core.source_system WHERE code = '{}'"
        cust = "SELECT customer_id FROM core.customer WHERE display_name = '{}'"
        ident = (
            "SELECT i.source_identity_id FROM core.source_identity i JOIN core.source_system s USING (source_system_id) "
            "WHERE s.code = '{}' AND i.source_key = '{}'"
        )
        return {
            "sid_new": q(sid.format("s_new")),
            "sid_old": q(sid.format("s_old")),
            "sid_crm": q(sid.format("s_crm")),
            "ident": q(ident.format("s_new", "A1")),
            "ident3": q(ident.format("s_crm", "A3")),
            "t300": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'T-300'"),
            "t100": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'T-100'"),
            "t200": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'T-200'"),
            "tdel": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'G-DEL'"),
            "ra": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'G-RA'"),
            "rb": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'G-RB'"),
            "rc": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'G-RC'"),
            "rd": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'G-RD'"),
            "ha": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'G-HA'"),
            "hb": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'G-HB'"),
            "al1": q("SELECT alert_id FROM core.alert WHERE source_key = 'AL-1'"),
            "aldel": q("SELECT alert_id FROM core.alert WHERE source_key = 'G-ALDEL'"),
            "aldel2": q("SELECT alert_id FROM core.alert WHERE source_key = 'G-ALDEL2'"),
            "pol": q("SELECT sla_policy_id FROM core.sla_policy WHERE name = 'g seed pol'"),
            "lpA": q(cust.format("G A")),
            "lpB": q(cust.format("G B")),
            "lpC": q(cust.format("G C")),
            "lpD": q(cust.format("G D")),
            "prop": q(
                "SELECT identity_link_id FROM core.identity_link WHERE link_status = 'proposed' ORDER BY 1 LIMIT 1"
            ),
            "linkend": q(
                "SELECT l.identity_link_id FROM core.identity_link l JOIN core.source_identity i USING (source_identity_id) "
                "JOIN core.source_system s USING (source_system_id) JOIN core.customer c USING (customer_id) "
                "WHERE s.code = 's_crm' AND i.source_key = 'A1' AND c.display_name = 'Child Co'"
            ),
            "child": q(cust.format("Child Co")),
            "parent": q(cust.format("Parent Co")),
            "other": q(cust.format("Other Co")),
            "cut_t": cut("s_old", "s_new", "ticket", False),
            "cut_a": cut("s_old", "s_new", "alert", True),
            "cut_t1": cut("s_old", "s_new", "ticket", True),
            "cut_x": cut("s_crm", "s_new", "alert", False),
            "cut_x1": cut("s_crm", "s_new", "alert", True),
            "cut_d": cut("s_old", "s_crm", "ticket", False),
            "cut_d1": cut("s_old", "s_crm", "alert", True),
            "as": q("SELECT assignee_id FROM core.assignee WHERE source_key = 'g-seed'"),
            "team1": q("SELECT team_id FROM core.team WHERE code = 'g_team'"),
            "team2": q("SELECT team_id FROM core.team WHERE code = 'g_team2'"),
            "sl2": q("SELECT sold_line_id FROM core.sold_line WHERE source_key = 'L-G2'"),
            "deal": q("SELECT deal_id FROM core.deal WHERE source_key = 'D-1'"),
            "sku": q("SELECT sku_id FROM core.sku WHERE sku_code = 'SKU-1'"),
            "alloc": q("SELECT min(identity_allocation_id) FROM core.identity_allocation"),
            "map": q("SELECT min(sku_offering_map_id) FROM core.sku_offering_map"),
            "offering": q("SELECT min(offering_id) FROM core.offering"),
            "off2": q("SELECT offering_id FROM core.offering WHERE code = 'g_off2'"),
            "off3": q("SELECT offering_id FROM core.offering WHERE code = 'g_off3'"),
            "ce2": q(
                "SELECT cost_entry_id FROM fin.cost_entry WHERE submission_id = '00000000-0000-0000-0000-000000000002'"
            ),
        }


# windows that disagree with the cut-over rows: one moved, one missing, one that no row asks for
_STALE_WINDOWS = (
    "UPDATE core.cutover_identity_window SET cutover_at = cutover_at + interval '1 day' "
    "WHERE (entity, source_identity_id, legacy_source_system_id) = "
    "(SELECT entity, source_identity_id, legacy_source_system_id FROM core.cutover_identity_window "
    "WHERE entity = 'ticket' ORDER BY source_identity_id LIMIT 1)",
    "DELETE FROM core.cutover_identity_window WHERE (entity, source_identity_id) = "
    "(SELECT entity, min(source_identity_id) FROM core.cutover_identity_window WHERE entity = 'alert' GROUP BY entity)",
    "INSERT INTO core.cutover_identity_window (entity, source_identity_id, legacy_source_system_id, "
    "successor_source_system_id, cutover_at) SELECT 'alert', source_identity_id, successor_source_system_id, "
    "legacy_source_system_id, now() FROM core.cutover_identity_window WHERE entity = 'alert' LIMIT 1",
)

ID_KEYS = [
    "sid_new",
    "sid_old",
    "sid_crm",
    "ident",
    "ident3",
    "t300",
    "t100",
    "t200",
    "tdel",
    "ra",
    "rb",
    "rc",
    "rd",
    "ha",
    "hb",
    "al1",
    "aldel",
    "aldel2",
    "pol",
    "lpA",
    "lpB",
    "lpC",
    "lpD",
    "prop",
    "linkend",
    "child",
    "parent",
    "other",
    "cut_t",
    "cut_a",
    "cut_t1",
    "cut_x",
    "cut_x1",
    "cut_d",
    "cut_d1",
    "as",
    "team1",
    "team2",
    "sl2",
    "deal",
    "sku",
    "alloc",
    "map",
    "offering",
    "off2",
    "off3",
    "ce2",
]

Q = "SELECT, INSERT ON summary.rebuild_queue"
# The column rights on the queue that each ``*_qcols`` writer holds, column by column: (SELECT columns, INSERT columns; found
# by removing one column at a time while the writer holds queue_xid and all its statements still pass). The
# README's smaller alternatives to the group queue are measured against them: with the group queue_xid added, the writers of the eight
# tables of the first note pass; core.source_cutover also reads and inserts source_identity_id (core.queue_identity_days), so its
# column set is not enough (see the variants at the end). The test ``test_each_queue_column_of_a_qcols_writer_is_needed`` re-checks
# that removing any one column fails some statement (the writers whose twin is refused are left out).
QMIN: dict[str, tuple[list[str], list[str]]] = {
    "deal_qcols": (
        ["scope", "source_identity_id", "processed_at"],
        ["scope", "source_identity_id", "reason"],
    ),
    "deal_offering_override_qcols": (
        ["scope", "processed_at"],
        ["scope", "reason"],
    ),
    "sold_line_qcols": (
        ["scope", "source_identity_id", "processed_at"],
        ["scope", "source_identity_id", "reason"],
    ),
    "sku_qcols": (["scope", "processed_at"], ["scope", "reason"]),
    "measure_definition_qcols": (["scope", "processed_at"], ["scope", "reason"]),
    "unit_conversion_qcols": (["scope", "processed_at"], ["scope", "reason"]),
    "allocation_qcols": (
        ["scope", "source_identity_id", "processed_at"],
        ["scope", "source_identity_id", "reason"],
    ),
    "sku_offering_map_qcols": (["scope", "processed_at"], ["scope", "reason"]),
    "source_cutover_qcols": (
        ["scope", "from_day", "processed_at"],
        ["scope", "from_day", "reason"],
    ),
}


def qmin(name: str) -> list[str]:
    """The column rights on the queue of the writer ``name`` (see ``QMIN``)."""
    sel, ins = QMIN[name]
    return [
        f"SELECT ({', '.join(sel)}) ON summary.rebuild_queue",
        f"INSERT ({', '.join(ins)}) ON summary.rebuild_queue",
    ]


OVERRIDE_RIGHTS = [
    "INSERT (deal_id, offering_id, mode, decided_by) ON core.deal_offering_override",
    "SELECT (deal_id, offering_id) ON core.deal_offering_override",
    "UPDATE (note) ON core.deal_offering_override",
    "DELETE ON core.deal_offering_override",
]
ALL4 = "SELECT, INSERT, UPDATE, DELETE"
CORE = "USAGE ON SCHEMA core"
FIN = "USAGE ON SCHEMA fin"
SUMMARY = "USAGE ON SCHEMA summary"


def writers(i: dict[str, int]) -> list[Writer]:
    """Every writer, with the statements that point at the rows of ``i`` (see ``helper_rows``)."""

    def ins(table: str, cols: str, vals: str, new: bool = True) -> Stmt:
        return Stmt(f"INSERT INTO {table} ({cols}) VALUES ({vals})", new)

    def override(new: bool) -> list[Stmt]:
        # insert, update and delete of an override, and an update that changes no row (the statement trigger still fires)
        table = "core.deal_offering_override"
        return [
            ins(
                table,
                "deal_id, offering_id, mode, decided_by",
                f"{i['deal']}, {i['off3']}, 'sum', 'g'",
                new,
            ),
            Stmt(
                f"UPDATE {table} SET note = 'n' WHERE deal_id = {i['deal']} AND offering_id = {i['offering']}",
                new,
            ),
            Stmt(f"UPDATE {table} SET note = 'n' WHERE deal_id = -1", new, no_group=True),
            Stmt(
                f"DELETE FROM {table} WHERE deal_id = {i['deal']} AND offering_id = {i['off2']}",
                new,
            ),
        ]

    cutover_cols = "legacy_source_system_id, successor_source_system_id, entity, customer_id, cutover_at, decided_by"
    ws = [
        Writer(
            "ticket",
            ("core.ticket",),
            [
                ins(
                    "core.ticket",
                    "source_system_id, source_key, source_identity_id, opened_at",
                    f"{i['sid_new']}, 'G-1', {i['ident']}, '2026-05-06'",
                ),
                Stmt(
                    f"UPDATE core.ticket SET resolved_at = '2026-05-10' WHERE ticket_id = {i['t300']}"
                ),
                Stmt(f"DELETE FROM core.ticket WHERE ticket_id = {i['tdel']}"),
                Stmt(
                    f"UPDATE core.ticket SET source_url = 'https://new.example/g' WHERE ticket_id = {i['t300']}",
                ),  # new since b0003: the update trigger reads core.norm_status (group ticket_read)
            ],
            [CORE, f"{ALL4} ON core.ticket"],
            ["queue", "ticket_read"],
        ),
        # Roles that update tickets with COLUMN-level rights. The update branch of core.queue_ticket_rebuild reads
        # core.ticket itself (for every update, bookkeeping columns included), such a role
        # needs table-level SELECT on core.ticket (group ticket_read), or the six columns of the group ticket_read_cols (writer
        # ticket_six_cols), whatever it holds already.
        Writer(  # SELECT (ticket_id) only, to find the row
            "ticket_col_status",
            ("core.ticket",),
            [
                Stmt(
                    f"UPDATE core.ticket SET resolved_at = '2026-05-10' WHERE ticket_id = {i['t300']}"
                )
            ],
            [CORE, "SELECT (ticket_id) ON core.ticket", "UPDATE (resolved_at) ON core.ticket"],
            ["queue", "ticket_read"],
        ),
        Writer(  # UPDATE without any SELECT: no WHERE clause, nothing is read
            "ticket_col_nosel",
            ("core.ticket",),
            [Stmt("UPDATE core.ticket SET source_url = 'https://new.example/g2'")],
            [CORE, "UPDATE (source_url) ON core.ticket"],
            ["ticket_read"],
        ),
        Writer(  # an upsert: INSERT, SELECT of the conflict key only, UPDATE of one column
            "ticket_upsert",
            ("core.ticket",),
            [
                Stmt(
                    "INSERT INTO core.ticket (source_system_id, source_key, opened_at) "
                    f"VALUES ({i['sid_new']}, 'T-300', '2026-05-05') "
                    "ON CONFLICT (source_system_id, source_key) DO UPDATE SET resolved_at = '2026-05-10'"
                )
            ],
            [
                CORE,
                "INSERT ON core.ticket",
                "SELECT (source_system_id, source_key) ON core.ticket",
                "UPDATE (resolved_at) ON core.ticket",
            ],
            ["queue", "ticket_read"],
        ),
        Writer(  # a bookkeeping column only: no queue rows, but the trigger still reads core.ticket
            "ticket_col_url",
            ("core.ticket",),
            [
                Stmt(
                    f"UPDATE core.ticket SET source_url = 'https://new.example/g3' WHERE ticket_id = {i['t300']}"
                )
            ],
            [CORE, "SELECT (ticket_id) ON core.ticket", "UPDATE (source_url) ON core.ticket"],
            ["ticket_read"],
        ),
        Writer(  # a chained insert with table-level SELECT and the queue, which this writer holds: nothing more is needed
            "ticket_chain",
            ("core.ticket",),
            [
                ins(
                    "core.ticket",
                    "source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id",
                    f"{i['sid_new']}, 'G-2', {i['ident']}, '2026-05-08', {i['t200']}",
                    new=False,
                )
            ],
            [CORE, SUMMARY, "SELECT, INSERT ON core.ticket", Q],
        ),
        Writer(
            "alert",
            ("core.alert",),
            [
                ins(
                    "core.alert",
                    "received_at, source_system_id, source_key, source_identity_id",
                    f"'2026-06-02', {i['sid_new']}, 'G-AL', {i['ident']}",
                ),
                Stmt(
                    f"UPDATE core.alert SET closed_at = now() WHERE alert_id = {i['al1']} "
                    f"AND received_at = '2026-06-01 10:00'"
                ),
                Stmt(
                    f"UPDATE core.alert SET source_url = 'https://new.example/a' WHERE alert_id = {i['al1']} "
                    f"AND received_at = '2026-06-01 10:00'",
                    new=False,
                ),
                Stmt(
                    f"DELETE FROM core.alert WHERE alert_id = {i['aldel']} AND received_at = '2026-06-03'"
                ),
            ],
            [CORE, f"{ALL4} ON core.alert"],
            ["queue"],
        ),
        Writer(
            "alert_partition",
            ("core.alert_2026",),
            [
                ins(
                    "core.alert_2026",
                    "received_at, source_system_id, source_key, source_identity_id",
                    f"'2026-06-02', {i['sid_new']}, 'G-AL2', {i['ident']}",
                ),
                Stmt(
                    f"UPDATE core.alert_2026 SET closed_at = now() WHERE alert_id = {i['al1']} "
                    f"AND received_at = '2026-06-01 10:00'"
                ),
                Stmt(
                    f"DELETE FROM core.alert_2026 WHERE alert_id = {i['aldel2']} AND received_at = '2026-06-04'"
                ),
            ],
            [CORE, f"{ALL4} ON core.alert_2026"],
            ["queue"],
        ),
        Writer(
            "ticket_sla_result",
            ("core.ticket_sla_result",),
            [
                ins(
                    "core.ticket_sla_result",
                    "ticket_id, sla_policy_id, elapsed_seconds, met",
                    f"{i['t100']}, {i['pol']}, 5, false",
                ),
                Stmt(
                    f"UPDATE core.ticket_sla_result SET met = NOT met WHERE ticket_id = {i['t300']} "
                    f"AND sla_policy_id = {i['pol']}"
                ),
                Stmt(
                    f"DELETE FROM core.ticket_sla_result WHERE ticket_id = {i['t300']} AND sla_policy_id = {i['pol']}"
                ),
            ],
            [CORE, f"{ALL4} ON core.ticket_sla_result"],
            ["queue", "sla_result"],
        ),
        Writer(
            "identity_link",
            ("core.identity_link",),
            [
                ins(
                    "core.identity_link",
                    "source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from",
                    f"{i['ident3']}, {i['child']}, 'manual', 1, 'confirmed', 'g', '2025-01-01'",
                ),
                Stmt(
                    f"UPDATE core.identity_link SET link_status = 'confirmed', decided_by = 'g', decided_at = now() "
                    f"WHERE identity_link_id = {i['prop']}"
                ),
                Stmt(
                    f"UPDATE core.identity_link SET valid_to = '2026-05-01' WHERE identity_link_id = {i['linkend']}"
                ),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                "INSERT ON summary.rebuild_queue",
                "SELECT, INSERT, UPDATE ON core.identity_link",
                "SELECT ON core.customer",
            ],
            ["queue", "cutover_read", "cutover_new"],
            step2=True,
        ),
        Writer(
            "customer",
            ("core.customer",),
            [
                Stmt(
                    f"UPDATE core.customer SET source_parent_customer_id = {i['child']} WHERE customer_id = {i['other']}"
                ),
                Stmt(f"SELECT core.merge_customer({i['lpA']}, {i['child']}, 'g')"),
                Stmt(
                    f"UPDATE core.customer SET display_name = 'G B renamed' WHERE customer_id = {i['lpB']}",
                    new=False,
                ),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                "INSERT ON summary.rebuild_queue",
                "SELECT, UPDATE ON core.customer",
                "SELECT, INSERT, UPDATE ON core.identity_link",
            ],
            ["queue", "cutover_read", "cutover_new"],
        ),
        Writer(
            "source_cutover",
            ("core.source_cutover",),
            [
                ins(
                    "core.source_cutover",
                    cutover_cols,
                    f"{i['sid_old']}, {i['sid_crm']}, 'alert', NULL, '2026-05-01', 'g'",
                ),
                ins(
                    "core.source_cutover",
                    cutover_cols,
                    f"{i['sid_old']}, {i['sid_crm']}, 'ticket', {i['child']}, '2026-05-02', 'g'",
                ),
                Stmt(
                    f"UPDATE core.source_cutover SET cutover_at = '2026-03-02' WHERE source_cutover_id = {i['cut_t']}"
                ),
                Stmt(
                    f"UPDATE core.source_cutover SET cutover_at = '2026-03-12' WHERE source_cutover_id = {i['cut_t1']}"
                ),
                Stmt(
                    f"UPDATE core.source_cutover SET entity = 'ticket' WHERE source_cutover_id = {i['cut_x']}"
                ),
                Stmt(
                    f"UPDATE core.source_cutover SET entity = 'ticket' WHERE source_cutover_id = {i['cut_x1']}"
                ),
                Stmt(f"DELETE FROM core.source_cutover WHERE source_cutover_id = {i['cut_d']}"),
                Stmt(f"DELETE FROM core.source_cutover WHERE source_cutover_id = {i['cut_d1']}"),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                Q,
                f"{ALL4} ON core.source_cutover",
                "SELECT ON summary.day_state",
            ],
            ["cutover_read", "cutover_new"],
        ),
        Writer(
            "assignee",
            ("core.assignee",),
            [
                ins(
                    "core.assignee",
                    "source_system_id, source_key, team_id",
                    f"{i['sid_new']}, 'g-as', {i['team1']}",
                ),
                Stmt(
                    f"UPDATE core.assignee SET team_id = {i['team2']} WHERE assignee_id = {i['as']}"
                ),
                Stmt(f"DELETE FROM core.assignee WHERE assignee_id = {i['as']}"),
            ],
            [CORE, f"{ALL4} ON core.assignee"],
            ["audit_core"],
        ),
        Writer(
            "sku",
            ("core.sku",),
            [
                ins(
                    "core.sku",
                    "source_system_id, sku_code, name, is_ignored",
                    f"{i['sid_crm']}, 'G-SKU', 'x', true",
                ),
                Stmt(f"UPDATE core.sku SET is_ignored = true WHERE sku_id = {i['sku']}"),
            ],
            [CORE, SUMMARY, "SELECT, INSERT, UPDATE ON core.sku", Q],
            ["audit_core"],
        ),
        Writer(
            "measure_definition",
            ("core.measure_definition",),
            [
                ins(
                    "core.measure_definition",
                    "code, name, measure_kind, source_system_id",
                    f"'g_m', 'G', 'usage', {i['sid_crm']}",
                )
            ],
            [CORE, SUMMARY, "INSERT ON core.measure_definition", Q],
            ["audit_core"],
        ),
        Writer(
            "shared_key_rule",
            ("core.shared_key_rule",),
            [
                ins(
                    "core.shared_key_rule",
                    "source_system_a, source_system_b",
                    f"{i['sid_new']}, {i['sid_crm']}",
                )
            ],
            [CORE, "INSERT ON core.shared_key_rule"],
            ["audit_core"],
        ),
        Writer(  # a curated mapping table: code_kind 'severity' needs exactly norm_severity
            "code_map",
            ("core.code_map",),
            [
                ins(
                    "core.code_map",
                    "source_system_id, entity, code_kind, source_value, norm_severity",
                    f"{i['sid_new']}, 'ticket', 'severity', 'g-sev', 'high'",
                )
            ],
            [CORE, "INSERT ON core.code_map"],
            ["audit_core"],
        ),
        Writer(
            "source_domain",
            ("core.source_domain",),
            [ins("core.source_domain", "code, name", "'g_domain', 'G domain'")],
            [CORE, "INSERT ON core.source_domain"],
            ["audit_core"],
        ),
        Writer(
            "team_function",
            ("core.team_function",),
            [ins("core.team_function", "code, name", "'g_function', 'G function'")],
            [CORE, "INSERT ON core.team_function"],
            ["audit_core"],
        ),
        Writer(
            "product_map",
            ("core.product_map",),
            [
                ins(
                    "core.product_map",
                    "source_system_id, source_product, map_status",
                    f"{i['sid_new']}, 'g-product', 'unmapped'",
                )
            ],
            [CORE, "INSERT ON core.product_map"],
            ["audit_core"],
        ),
        Writer(
            "labor_rate",
            ("fin.labor_rate",),
            [
                ins(
                    "fin.labor_rate",
                    "team_id, currency, hourly_rate, valid_from, entered_by",
                    f"{i['team1']}, 'USD', 50, '2026-01-01', 'g'",
                )
            ],
            [FIN, "INSERT ON fin.labor_rate"],
            ["audit_fin"],
        ),
        Writer(
            "sla_policy",
            ("core.sla_policy",),
            [
                ins(
                    "core.sla_policy",
                    "source_system_id, name, metric, target_seconds",
                    f"{i['sid_new']}, 'g pol', 'time_to_acknowledge', 60",
                )
            ],
            [CORE, "INSERT ON core.sla_policy"],
            ["audit_core"],
        ),
        Writer(
            "unit_conversion",
            ("core.unit_conversion",),
            [
                ins(
                    "core.unit_conversion",
                    "from_unit_code, to_unit_code, factor",
                    "'endpoint', 'server', 2",
                )
            ],
            [CORE, SUMMARY, "INSERT ON core.unit_conversion", Q],
            ["audit_core"],
        ),
        Writer(
            "identity_xref",
            ("core.identity_xref",),
            [
                ins(
                    "core.identity_xref",
                    "source_identity_id, ref_source_system_id, ref_source_key, evidence",
                    f"{i['ident3']}, {i['sid_old']}, 'yy', 'manual'",
                )
            ],
            [CORE, "INSERT ON core.identity_xref"],
            ["audit_core"],
        ),
        Writer(
            "fx_rate",
            ("fin.fx_rate",),
            [
                ins(
                    "fin.fx_rate",
                    "currency, rate_date, rate_to_usd",
                    "'JPY', '2026-01-01', 0.007",
                )
            ],
            [FIN, "INSERT ON fin.fx_rate"],
            ["audit_fin"],
        ),
        Writer(
            "sold_line_price",
            ("fin.sold_line_price",),
            [
                ins(
                    "fin.sold_line_price",
                    "sold_line_id, currency, total_amount, amount_basis",
                    f"{i['sl2']}, 'EUR', 5, 'annual'",
                )
            ],
            [FIN, "INSERT ON fin.sold_line_price"],
            ["audit_fin"],
        ),
        Writer(  # nothing new: the superseding insert needs UPDATE (is_superseded) on fin.cost_entry as well
            "cost_entry",
            ("fin.cost_entry",),
            [
                ins(
                    "fin.cost_entry",
                    "submission_id, cost_category, period_start, period_end, amount, currency, entered_by, "
                    "supersedes_entry_id",
                    f"'00000000-0000-0000-0000-000000000003', 'analyst_labor', '2026-01-01', '2026-01-31', 1300, "
                    f"'USD', 'g', {i['ce2']}",
                    new=False,
                )
            ],
            [
                FIN,
                "SELECT, INSERT ON fin.cost_entry",
                "UPDATE (is_superseded) ON fin.cost_entry",
                "INSERT ON fin.audit_log",
            ],
        ),
        # Inserts and deletes of tickets read core.ticket as the caller when the ticket is in a migration chain (README
        # "Grants": ticket_read), an unchained row never reaches the read, so these roles
        # pass with the queue only on unchained rows (``short_ok``) and are refused on chained ones. ``short`` is what the
        # old text named (the queue only): the tests refuse it where it is not enough.
        Writer(  # an ordinary chained insert needs the chain columns and opened_at
            "ticket_col_ins",
            ("core.ticket",),
            [
                ins(
                    "core.ticket",
                    "source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id",
                    f"{i['sid_new']}, 'G-C1', {i['ident']}, '2026-05-08', {i['rc']}",
                ),
                Stmt(
                    "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                    f"migrated_from_ticket_id) VALUES ({i['sid_new']}, 'G-C2', {i['ident']}, '2026-05-09', {i['rd']})"
                ),
                # an unchained row never reaches the read: nothing new (why a quick test passes)
                Stmt(
                    "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) "
                    f"VALUES ({i['sid_new']}, 'G-3', {i['ident']}, '2026-05-06')",
                    new=False,
                ),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id) ON core.ticket",
                "SELECT (ticket_id, chain_root_ticket_id, chain_depth, opened_at) ON core.ticket",
                Q,
            ],
            ["queue", "ticket_read"],
            keep=NORM_STATUS_KEEP,
        ),
        Writer(  # a chained insert in audit mode: the trigger does not skip audit-mode rows
            "ticket_col_ins_audit",
            ("core.ticket",),
            [
                ins(
                    "core.ticket",
                    "source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id, is_audit_mode",
                    f"{i['sid_new']}, 'G-C3', {i['ident']}, '2026-05-08', {i['rc']}, true",
                ),
            ],
            [
                CORE,
                "INSERT (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id, "
                "is_audit_mode) ON core.ticket",
                "SELECT (ticket_id, chain_root_ticket_id, chain_depth) ON core.ticket",
            ],
            ["queue", "ticket_read"],
            keep=NORM_STATUS_KEEP,
        ),
        Writer(  # deletes with DELETE and the key column to find the row: a chained leaf, a whole chain, an unchained row
            "ticket_col_del",
            ("core.ticket",),
            [
                Stmt(f"DELETE FROM core.ticket WHERE ticket_id = {i['ha']}"),
                Stmt(f"DELETE FROM core.ticket WHERE ticket_id IN ({i['rb']}, {i['hb']})"),
                Stmt(f"DELETE FROM core.ticket WHERE ticket_id = {i['tdel']}"),
            ],
            [CORE, "DELETE ON core.ticket", "SELECT (ticket_id) ON core.ticket"],
            ["queue", "ticket_read"],
            keep=NORM_STATUS_KEEP,
        ),
        Writer(  # DELETE and no SELECT: the shape that reads no column
            "ticket_del_only",
            ("core.ticket",),
            [
                Stmt(
                    "DELETE FROM core.ticket",
                    prep=("DELETE FROM core.ticket_sla_result",),
                )
            ],
            [CORE, "DELETE ON core.ticket"],
            ["queue", "ticket_read"],
            keep=NORM_STATUS_KEEP,
        ),
        # The README's group ticket_read_cols (the six columns the triggers read, instead of ticket_read): one role for every
        # shape, chained or not: updates, inserts (audit mode too) and deletes. It holds the queue and the columns the triggers read.
        Writer(
            "ticket_six_cols",
            ("core.ticket",),
            [
                ins(
                    "core.ticket",
                    "source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id",
                    f"{i['sid_new']}, 'G-C4', {i['ident']}, '2026-05-08', {i['rc']}",
                ),
                Stmt(
                    "INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at, "
                    f"migrated_from_ticket_id, is_audit_mode) VALUES ({i['sid_new']}, 'G-C5', {i['ident']}, "
                    f"'2026-05-09', {i['rd']}, true)"
                ),
                Stmt(
                    f"UPDATE core.ticket SET resolved_at = '2026-05-10' WHERE ticket_id = {i['t200']}"
                ),
                Stmt(
                    f"UPDATE core.ticket SET resolved_at = '2026-05-10' WHERE ticket_id = {i['t300']}"
                ),
                Stmt(
                    f"UPDATE core.ticket SET source_url = 'https://new.example/g6' WHERE ticket_id = {i['t200']}"
                ),
                Stmt(f"DELETE FROM core.ticket WHERE ticket_id = {i['ha']}"),
                Stmt(f"DELETE FROM core.ticket WHERE ticket_id IN ({i['rb']}, {i['hb']})"),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT (source_system_id, source_key, source_identity_id, opened_at, migrated_from_ticket_id, "
                "is_audit_mode) ON core.ticket",
                "UPDATE (resolved_at, source_url) ON core.ticket",
                "DELETE ON core.ticket",
                "SELECT (ticket_id, chain_root_ticket_id, chain_depth, opened_at) ON core.ticket",
                Q,
            ],
            ["queue", "ticket_read_cols"],
        ),
        # The same shapes with column-level rights for the other writers: none of them reads its own table in a way the
        # README does not name, so each passes with the groups the README names for it (and the exclusions of the derived-needs test
        # rest on these roles passing).
        Writer(
            "alert_col",
            ("core.alert",),
            [
                ins(
                    "core.alert",
                    "received_at, source_system_id, source_key, source_identity_id",
                    f"'2026-06-02', {i['sid_new']}, 'G-ALC', {i['ident']}",
                ),
                Stmt(
                    f"UPDATE core.alert SET closed_at = now() WHERE alert_id = {i['al1']} "
                    f"AND received_at = '2026-06-01 10:00'"
                ),
                Stmt("UPDATE core.alert SET source_url = 'https://new.example/ac'", new=False),
                Stmt(
                    f"DELETE FROM core.alert WHERE alert_id = {i['aldel']} AND received_at = '2026-06-03'"
                ),
            ],
            [
                CORE,
                "INSERT (received_at, source_system_id, source_key, source_identity_id) ON core.alert",
                "SELECT (alert_id, received_at) ON core.alert",
                "UPDATE (closed_at, source_url) ON core.alert",
                "DELETE ON core.alert",
            ],
            ["queue"],
        ),
        Writer(
            "alert_partition_col",
            ("core.alert_2026",),
            [
                ins(
                    "core.alert_2026",
                    "received_at, source_system_id, source_key, source_identity_id",
                    f"'2026-06-02', {i['sid_new']}, 'G-ALP', {i['ident']}",
                ),
                Stmt(
                    f"UPDATE core.alert_2026 SET closed_at = now() WHERE alert_id = {i['al1']} "
                    f"AND received_at = '2026-06-01 10:00'"
                ),
                Stmt("UPDATE core.alert_2026 SET source_url = 'https://new.example/ap'", new=False),
                Stmt(
                    f"DELETE FROM core.alert_2026 WHERE alert_id = {i['aldel2']} AND received_at = '2026-06-04'"
                ),
            ],
            [
                CORE,
                "INSERT (received_at, source_system_id, source_key, source_identity_id) ON core.alert_2026",
                "SELECT (alert_id, received_at) ON core.alert_2026",
                "UPDATE (closed_at, source_url) ON core.alert_2026",
                "DELETE ON core.alert_2026",
            ],
            ["queue"],
        ),
        Writer(
            "ticket_sla_result_col",
            ("core.ticket_sla_result",),
            [
                ins(
                    "core.ticket_sla_result",
                    "ticket_id, sla_policy_id, elapsed_seconds, met",
                    f"{i['t100']}, {i['pol']}, 5, false",
                ),
                Stmt(
                    f"UPDATE core.ticket_sla_result SET met = NOT met WHERE ticket_id = {i['t300']} "
                    f"AND sla_policy_id = {i['pol']}"
                ),
                Stmt(
                    f"DELETE FROM core.ticket_sla_result WHERE ticket_id = {i['t300']} AND sla_policy_id = {i['pol']}"
                ),
            ],
            [
                CORE,
                "INSERT (ticket_id, sla_policy_id, elapsed_seconds, met) ON core.ticket_sla_result",
                "SELECT (ticket_id, sla_policy_id, met) ON core.ticket_sla_result",
                "UPDATE (met) ON core.ticket_sla_result",
                "DELETE ON core.ticket_sla_result",
            ],
            ["queue", "sla_result"],
        ),
        Writer(
            "identity_link_col",
            ("core.identity_link",),
            [
                ins(
                    "core.identity_link",
                    "source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from",
                    f"{i['ident3']}, {i['child']}, 'manual', 1, 'confirmed', 'g', '2025-01-01'",
                ),
                Stmt(
                    f"UPDATE core.identity_link SET link_status = 'confirmed', decided_by = 'g', decided_at = now() "
                    f"WHERE identity_link_id = {i['prop']}"
                ),
                Stmt(
                    f"UPDATE core.identity_link SET valid_to = '2026-05-01' WHERE identity_link_id = {i['linkend']}"
                ),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                "INSERT ON summary.rebuild_queue",
                "SELECT ON core.customer",
                "INSERT (source_identity_id, customer_id, match_method, confidence, link_status, decided_by, valid_from) "
                "ON core.identity_link",
                "SELECT (identity_link_id) ON core.identity_link",
                "UPDATE (link_status, decided_by, decided_at, valid_to) ON core.identity_link",
            ],
            ["queue", "cutover_read", "cutover_new"],
            step2=True,
        ),
        Writer(
            "customer_col",
            ("core.customer",),
            [
                Stmt(
                    f"UPDATE core.customer SET source_parent_customer_id = {i['child']} WHERE customer_id = {i['other']}"
                ),
                Stmt(
                    f"UPDATE core.customer SET display_name = 'G B renamed' WHERE customer_id = {i['lpB']}",
                    new=False,
                ),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                "INSERT ON summary.rebuild_queue",
                "SELECT (customer_id, merged_into_customer_id, parent_customer_id) ON core.customer",
                "UPDATE (source_parent_customer_id, display_name) ON core.customer",
            ],
            ["queue", "cutover_read", "cutover_new"],
        ),
        Writer(
            "source_cutover_col",
            ("core.source_cutover",),
            [
                ins(
                    "core.source_cutover",
                    cutover_cols,
                    f"{i['sid_old']}, {i['sid_crm']}, 'alert', NULL, '2026-05-01', 'g'",
                ),
                ins(
                    "core.source_cutover",
                    cutover_cols,
                    f"{i['sid_old']}, {i['sid_crm']}, 'ticket', {i['child']}, '2026-05-02', 'g'",
                ),
                Stmt(
                    f"UPDATE core.source_cutover SET cutover_at = '2026-03-02' WHERE source_cutover_id = {i['cut_t']}"
                ),
                Stmt(
                    f"UPDATE core.source_cutover SET cutover_at = '2026-03-12' WHERE source_cutover_id = {i['cut_t1']}"
                ),
                Stmt(
                    f"UPDATE core.source_cutover SET entity = 'ticket' WHERE source_cutover_id = {i['cut_x']}"
                ),
                Stmt(
                    f"UPDATE core.source_cutover SET entity = 'ticket' WHERE source_cutover_id = {i['cut_x1']}"
                ),
                Stmt(f"DELETE FROM core.source_cutover WHERE source_cutover_id = {i['cut_d']}"),
                Stmt(f"DELETE FROM core.source_cutover WHERE source_cutover_id = {i['cut_d1']}"),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                Q,
                "SELECT ON summary.day_state",
                f"INSERT ({cutover_cols}) ON core.source_cutover",
                "SELECT (source_cutover_id) ON core.source_cutover",
                "UPDATE (cutover_at, entity) ON core.source_cutover",
                "DELETE ON core.source_cutover",
            ],
            ["cutover_read", "cutover_new"],
        ),
        Writer(
            "allocation_col",
            ("core.identity_allocation",),
            [
                ins(
                    "core.identity_allocation",
                    "source_identity_id, customer_id, share, valid_from, decided_by",
                    f"{i['ident3']}, {i['child']}, 0.5, '2026-02-01', 'g'",
                    new=False,
                ),
                Stmt(
                    f"UPDATE core.identity_allocation SET note = 'n' WHERE identity_allocation_id = {i['alloc']}",
                    new=False,
                ),
                Stmt(
                    f"DELETE FROM core.identity_allocation WHERE identity_allocation_id = {i['alloc']}",
                    new=False,
                ),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                Q,
                "INSERT (source_identity_id, customer_id, share, valid_from, decided_by) ON core.identity_allocation",
                "SELECT (identity_allocation_id, source_identity_id, share, valid_from, valid_to) "
                "ON core.identity_allocation",
                "UPDATE (note) ON core.identity_allocation",
                "DELETE ON core.identity_allocation",
            ],
        ),
        Writer(
            "sku_offering_map_col",
            ("core.sku_offering_map",),
            [
                ins(
                    "core.sku_offering_map",
                    "sku_id, offering_id, quantity_rule, decided_by, valid_from, valid_to",
                    f"{i['sku']}, {i['offering']}, 'inherit', 'g', '1800-01-01', '1850-01-01'",
                    new=False,
                ),
                Stmt(
                    f"UPDATE core.sku_offering_map SET note = 'n' WHERE sku_offering_map_id = {i['map']}",
                    new=False,
                ),
                Stmt(
                    f"DELETE FROM core.sku_offering_map WHERE sku_offering_map_id = {i['map']}",
                    new=False,
                ),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                Q,
                "INSERT (sku_id, offering_id, quantity_rule, decided_by, valid_from, valid_to) "
                "ON core.sku_offering_map",
                "SELECT (sku_offering_map_id) ON core.sku_offering_map",
                "UPDATE (note) ON core.sku_offering_map",
                "DELETE ON core.sku_offering_map",
            ],
        ),
        Writer(  # nothing new at table-level rights on the queue: the three statements,
            "deal_offering_override_col",
            ("core.deal_offering_override",),
            override(new=False),
            [CORE, SUMMARY, "INSERT ON core.audit_log", Q, *OVERRIDE_RIGHTS],
        ),
        Writer(
            "deal_col",
            ("core.deal",),
            [
                Stmt(
                    f"UPDATE core.deal SET norm_stage = 'lost' WHERE deal_id = {i['deal']}",
                    new=False,
                )
            ],
            [
                CORE,
                SUMMARY,
                Q,
                "SELECT (deal_id) ON core.deal",
                "UPDATE (norm_stage) ON core.deal",
            ],
        ),
        Writer(
            "sold_line_col",
            ("core.sold_line",),
            [
                ins(
                    "core.sold_line",
                    "deal_id, source_system_id, source_key, sku_id, quantity, unit_code",
                    f"{i['deal']}, {i['sid_crm']}, 'L-G4', {i['sku']}, 1, 'endpoint'",
                    new=False,
                )
            ],
            [
                CORE,
                SUMMARY,
                "INSERT (deal_id, source_system_id, source_key, sku_id, quantity, unit_code) ON core.sold_line",
                "SELECT ON core.deal",
                Q,
            ],
        ),
        Writer(  # column-level SELECT: the superseding insert also reads the flag and the link (mark_superseded, guard)
            "cost_entry_col",
            ("fin.cost_entry",),
            [
                ins(
                    "fin.cost_entry",
                    "submission_id, cost_category, period_start, period_end, amount, currency, entered_by, "
                    "supersedes_entry_id",
                    f"'00000000-0000-0000-0000-000000000003', 'analyst_labor', '2026-01-01', '2026-01-31', 1300, "
                    f"'USD', 'g', {i['ce2']}",
                )
            ],
            [
                FIN,
                "INSERT ON fin.cost_entry",
                "SELECT (cost_entry_id) ON fin.cost_entry",
                "UPDATE (is_superseded) ON fin.cost_entry",
                "INSERT ON fin.audit_log",
            ],
            ["cost_entry_read"],
        ),
        Writer(  # nothing new: deal changes that count queued their rebuild at 0007 already
            "deal",
            ("core.deal",),
            [
                Stmt(
                    f"UPDATE core.deal SET norm_stage = 'lost' WHERE deal_id = {i['deal']}",
                    new=False,
                )
            ],
            [CORE, SUMMARY, "SELECT, UPDATE ON core.deal", Q],
        ),
        Writer(
            "sold_line",
            ("core.sold_line",),
            [
                ins(
                    "core.sold_line",
                    "deal_id, source_system_id, source_key, sku_id, quantity, unit_code",
                    f"{i['deal']}, {i['sid_crm']}, 'L-G3', {i['sku']}, 1, 'endpoint'",
                    new=False,
                )
            ],
            [CORE, SUMMARY, "INSERT ON core.sold_line", "SELECT ON core.deal", Q],
        ),
        # Column-level rights where the README says "nothing more" for a table-level writer: the triggers read the queue's
        # column queued_xid, so a writer whose rights on summary.rebuild_queue are column-level needs the group queue as well,
        # and a role with column-level UPDATE on core.customer that merges needs merge_cols (the function now writes
        # parent_override_origin).
        Writer(
            "customer_merge_col",
            ("core.customer",),
            [
                Stmt(f"SELECT core.merge_customer({i['lpA']}, {i['child']}, 'g')"),
                Stmt(f"SELECT core.merge_customer({i['lpC']}, {i['lpD']}, 'g')"),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                "INSERT (scope, source_identity_id, customer_id, reason) ON summary.rebuild_queue",
                "SELECT ON core.customer",
                "UPDATE (source_parent_customer_id, parent_is_overridden, override_parent_customer_id, "
                "merged_into_customer_id) ON core.customer",
                "SELECT (source_identity_id, customer_id, confidence, link_status, valid_to) ON core.identity_link",
                "INSERT (source_identity_id, customer_id, match_method, confidence, link_status, valid_from, "
                "decided_by, decided_at, note) ON core.identity_link",
                "UPDATE (valid_to) ON core.identity_link",
            ],
            ["queue", "cutover_read", "merge_cols", "cutover_new"],
        ),
        Writer(
            "deal_qcols",
            ("core.deal",),
            [Stmt(f"UPDATE core.deal SET norm_stage = 'lost' WHERE deal_id = {i['deal']}")],
            [
                CORE,
                SUMMARY,
                *qmin("deal_qcols"),
                "SELECT (deal_id) ON core.deal",
                "UPDATE (norm_stage) ON core.deal",
            ],
            ["queue"],
        ),
        Writer(  # the same statements with column-level rights on the queue: refused at head without queue
            "deal_offering_override_qcols",
            ("core.deal_offering_override",),
            override(new=True),
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                *qmin("deal_offering_override_qcols"),
                *OVERRIDE_RIGHTS,
            ],
            ["queue"],
        ),
        Writer(
            "sold_line_qcols",
            ("core.sold_line",),
            [
                ins(
                    "core.sold_line",
                    "deal_id, source_system_id, source_key, sku_id, quantity, unit_code",
                    f"{i['deal']}, {i['sid_crm']}, 'L-G5', {i['sku']}, 1, 'endpoint'",
                )
            ],
            [
                CORE,
                SUMMARY,
                *qmin("sold_line_qcols"),
                "SELECT (deal_id, source_identity_id) ON core.deal",
                "INSERT (deal_id, source_system_id, source_key, sku_id, quantity, unit_code) ON core.sold_line",
            ],
            ["queue"],
        ),
        Writer(
            "sku_qcols",
            ("core.sku",),
            [Stmt(f"UPDATE core.sku SET is_ignored = true WHERE sku_id = {i['sku']}")],
            [
                CORE,
                SUMMARY,
                *qmin("sku_qcols"),
                "SELECT (sku_id) ON core.sku",
                "UPDATE (is_ignored) ON core.sku",
            ],
            ["audit_core", "queue"],
        ),
        Writer(
            "measure_definition_qcols",
            ("core.measure_definition",),
            [
                ins(
                    "core.measure_definition",
                    "code, name, measure_kind, source_system_id",
                    f"'g_m3', 'G', 'usage', {i['sid_crm']}",
                )
            ],
            [
                CORE,
                SUMMARY,
                *qmin("measure_definition_qcols"),
                "INSERT (code, name, measure_kind, source_system_id) ON core.measure_definition",
            ],
            ["audit_core", "queue"],
        ),
        Writer(
            "unit_conversion_qcols",
            ("core.unit_conversion",),
            [
                Stmt(
                    "UPDATE core.unit_conversion SET factor = 5 WHERE from_unit_code = 'server' AND to_unit_code = 'endpoint'"
                )
            ],
            [
                CORE,
                SUMMARY,
                *qmin("unit_conversion_qcols"),
                "SELECT (from_unit_code, to_unit_code) ON core.unit_conversion",
                "UPDATE (factor) ON core.unit_conversion",
            ],
            ["audit_core", "queue"],
        ),
        Writer(
            "allocation_qcols",
            ("core.identity_allocation",),
            [
                Stmt(
                    f"UPDATE core.identity_allocation SET share = 0.5 WHERE identity_allocation_id = {i['alloc']}"
                )
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                *qmin("allocation_qcols"),
                "SELECT (identity_allocation_id, source_identity_id, share, valid_from, valid_to) "
                "ON core.identity_allocation",
                "UPDATE (share) ON core.identity_allocation",
            ],
            ["queue"],
        ),
        Writer(
            "sku_offering_map_qcols",
            ("core.sku_offering_map",),
            [
                Stmt(
                    f"UPDATE core.sku_offering_map SET note = 'n' WHERE sku_offering_map_id = {i['map']}"
                )
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                *qmin("sku_offering_map_qcols"),
                "SELECT (sku_offering_map_id) ON core.sku_offering_map",
                "UPDATE (note) ON core.sku_offering_map",
            ],
            ["queue"],
        ),
        Writer(
            "source_cutover_qcols",
            ("core.source_cutover",),
            [
                Stmt(
                    f"UPDATE core.source_cutover SET cutover_at = '2026-03-02' WHERE source_cutover_id = {i['cut_t']}"
                ),
                ins(
                    "core.source_cutover",
                    cutover_cols,
                    f"{i['sid_old']}, {i['sid_crm']}, 'measure', NULL, '2026-05-01', 'g'",
                ),
                ins(
                    "core.source_cutover",
                    cutover_cols,
                    f"{i['sid_old']}, {i['sid_crm']}, 'ticket', {i['child']}, '2026-05-02', 'g'",
                ),
            ],
            [
                CORE,
                SUMMARY,
                "INSERT ON core.audit_log",
                *qmin("source_cutover_qcols"),
                "SELECT ON summary.day_state",
                "SELECT (source_cutover_id) ON core.source_cutover",
                "UPDATE (cutover_at) ON core.source_cutover",
                f"INSERT ({cutover_cols}) ON core.source_cutover",
            ],
            ["cutover_read", "queue", "cutover_new"],
        ),
        # the jobs: the functions exist only at head, the groups are made for them (README "Grants")
        Writer(
            "job_refresh",
            (),
            [Stmt("SELECT core.refresh_cutover_windows()", prep=_STALE_WINDOWS)],
            [],
            ["job_refresh"],
        ),
        Writer(
            "job_purge",
            (),
            [Stmt("SELECT summary.purge_rebuild_queue()")],
            [],
            ["job_purge"],
        ),
        Writer(
            "job_claim",
            (),
            [Stmt("SELECT * FROM summary.claim_rebuild()")],
            [],
            ["job_claim"],
        ),
    ]
    # The other ways to hold the queue rights, for every writer with column-level rights on the queue (``*_qcols``, the
    # columns of ``QMIN``). Not accounted per table (``tables``); the twin runs the tests of the columns.
    # * "xid": the columns and the README's smaller grant instead of queue (group queue_xid);
    # * "tsel": table-level SELECT on the queue and INSERT on the columns only, no group queue (a writer that holds that: the
    #   README says what it needs); the other groups stay.
    # core.source_cutover is refused in both: its cut-over refresh at commit also inserts and reads source_identity_id
    # (core.queue_identity_days), which the columns do not cover; "tsel_sid" is the same with INSERT on that column, which passes
    # (the cause).
    variants: list[Writer] = []
    for w in ws:
        if not w.name.endswith("_qcols"):
            continue
        ins = QMIN[w.name][1]
        rest = [b for b in w.base if "ON summary.rebuild_queue" not in b]
        groups = [g for g in w.groups if g != "queue"]
        cutover = "source_cutover" in w.name
        variants.append(
            replace(
                w,
                name=w.name.replace("_qcols", "_xid"),
                tables=(),
                groups=[*groups, "queue_xid"],
                variant="xid",
                refused=cutover,
            )
        )
        tsel_base = [
            *rest,
            "SELECT ON summary.rebuild_queue",
            f"INSERT ({', '.join(ins)}) ON summary.rebuild_queue",
        ]
        variants.append(
            replace(
                w,
                name=w.name.replace("_qcols", "_tsel"),
                tables=(),
                base=tsel_base,
                groups=groups,
                statements=[replace(st, new=bool(groups)) for st in w.statements],
                variant="tsel",
                refused=cutover,
            )
        )
        if cutover:
            variants.append(
                replace(
                    w,
                    name="source_cutover_tsel_sid",
                    tables=(),
                    base=[
                        *rest,
                        "SELECT ON summary.rebuild_queue",
                        f"INSERT ({', '.join([*ins, 'source_identity_id'])}) ON summary.rebuild_queue",
                    ],
                    groups=groups,
                    variant="tsel",
                )
            )
    ws += variants
    # A right that a README group gives is held through the group: the writers that write an audited table hold audit_core or
    # audit_fin, the writers of core.sold_line hold deal_read, and a base right that a group of the writer already gives is
    # not listed twice (the test that every documented privilege is needed would skip it).
    groups = readme_groups()
    for w in ws:
        before = (list(w.base), list(w.groups))
        bodies = " ".join(w.base)
        for marker, group in (
            ("ON core.audit_log", "audit_core"),
            ("ON fin.audit_log", "audit_fin"),
        ):
            if marker in bodies and group not in w.groups:
                w.groups = [*w.groups, group]
        if (
            re.fullmatch(r"sold_line(_col|_qcols|_xid|_tsel)?", w.name)
            and "deal_read" not in w.groups
        ):
            w.groups = [*w.groups, "deal_read"]
            w.base = [b for b in w.base if b != "SELECT ON core.deal"]
        given = {pair for g in w.groups for stmt in groups[g] for pair in privileges(stmt)}
        w.base = [
            b
            for b in w.base
            if not all(pair in given for pair in privileges(f"GRANT {b} TO <role>;"))
        ]
        if (w.base, w.groups) != before:
            # a right moved from the base to a group: nothing the writer does passes without the group any more
            w.statements = [replace(st, new=st.new or not st.no_group) for st in w.statements]
    return ws
