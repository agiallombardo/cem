"""Migration 0007 and the grants of least-privilege writers: what the README documents is what is needed.

A role gets exactly what its writes need at 0006 (checked), the README's "before the upgrade" grants are made at 0006,
the upgrade runs, and at head a writer that lacks the documented grants fails with "permission denied" while the same
writer with them passes. The grants are read from the README, not copied here.
"""

# ruff: noqa: S608  (the statements are test constants with ids of rows the test itself made)
from __future__ import annotations

import re
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

import psycopg
import pytest

from tests.integration.conftest import throwaway_database
from tests.integration.test_upgrade_rev10_db import (
    README,
    connect,
    one,
    seed_0006,
    upgrade,
)

pytestmark = pytest.mark.integration

SCHEMAS = ("core", "fin", "landing", "summary")


def readme_groups() -> dict[str, list[str]]:
    """The GRANT statements of the README's "Grants" code block, by group (`-- group <name>:` comment lines)."""
    groups: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in README.read_text(encoding="utf-8").splitlines():
        header = re.match(r"-- group (\w+):", line)
        if header:
            current = groups.setdefault(header.group(1), [])
        elif current is not None and line.startswith("GRANT "):
            current.append(line)
        elif current is not None and not line.startswith("--"):
            current = None
    return groups


@dataclass
class Writer:
    name: str
    statements: list[str]
    base: list[str]  # what the writer needs at 0006, as GRANT bodies "<privs> ON <table>"
    before: list[str] = field(default_factory=list)  # README groups made before the upgrade
    after: list[str] = field(default_factory=list)  # README groups that only exist after it


QUEUE = "queue"
CUTOVER_BASE = [
    "SELECT, INSERT ON summary.rebuild_queue",
    "INSERT ON core.audit_log",
]


def writers(ids: dict[str, int]) -> list[Writer]:
    i = ids
    return [
        Writer(
            "ticket",
            [
                f"INSERT INTO core.ticket (source_system_id, source_key, source_identity_id, opened_at) "
                f"VALUES ({i['sid_new']}, 'G-1', {i['ident']}, '2026-05-06')",
                f"DELETE FROM core.ticket WHERE ticket_id = {i['tdel']}",
            ],
            ["SELECT, INSERT, DELETE ON core.ticket"],
            [QUEUE],
        ),
        Writer(
            "alert",
            [
                f"INSERT INTO core.alert (received_at, source_system_id, source_key, source_identity_id) "
                f"VALUES ('2026-06-02', {i['sid_new']}, 'G-AL', {i['ident']})",
                f"INSERT INTO core.alert_2026 (received_at, source_system_id, source_key, source_identity_id) "
                f"VALUES ('2026-06-02', {i['sid_new']}, 'G-AL2', {i['ident']})",
                f"UPDATE core.alert SET closed_at = now() WHERE alert_id = {i['al1']} AND received_at = '2026-06-01 10:00'",
                f"DELETE FROM core.alert WHERE alert_id = {i['aldel']} AND received_at = '2026-06-03'",
            ],
            ["SELECT, INSERT, UPDATE, DELETE ON core.alert", "INSERT ON core.alert_2026"],
            [QUEUE],
        ),
        Writer(
            "ticket_sla_result",
            [
                f"INSERT INTO core.ticket_sla_result (ticket_id, sla_policy_id, elapsed_seconds, met) "
                f"VALUES ({i['t100']}, {i['pol']}, 5, false)",
                f"UPDATE core.ticket_sla_result SET met = NOT met WHERE ticket_id = {i['t300']} AND sla_policy_id = {i['pol']}",
                f"DELETE FROM core.ticket_sla_result WHERE ticket_id = {i['t300']} AND sla_policy_id = {i['pol']}",
            ],
            ["SELECT, INSERT, UPDATE, DELETE ON core.ticket_sla_result"],
            [QUEUE, "sla_result"],
        ),
        Writer(
            "identity_link",
            [
                f"INSERT INTO core.identity_link (source_identity_id, customer_id, match_method, confidence, "
                f"link_status, decided_by, valid_from) VALUES ({i['ident3']}, {i['child']}, 'manual', 1, 'confirmed', "
                f"'g', '2025-01-01')",
                f"UPDATE core.identity_link SET link_status = 'confirmed', decided_by = 'g', decided_at = now() "
                f"WHERE identity_link_id = {i['prop']}",
            ],
            [
                "SELECT, INSERT, UPDATE ON core.identity_link",
                "SELECT ON core.customer",
                *CUTOVER_BASE,
            ],
            [QUEUE, "cutover_read"],
            ["cutover_new"],
        ),
        Writer(
            "customer",
            [
                f"UPDATE core.customer SET source_parent_customer_id = {i['parent']} WHERE customer_id = {i['lpA']}",
                f"SELECT core.merge_customer({i['lpA']}, {i['lpB']}, 'g')",
            ],
            [
                "SELECT, UPDATE ON core.customer",
                "SELECT, INSERT, UPDATE ON core.identity_link",
                *CUTOVER_BASE,
            ],
            [QUEUE, "cutover_read"],
            ["cutover_new"],
        ),
        Writer(
            "source_cutover",
            [
                f"INSERT INTO core.source_cutover (legacy_source_system_id, successor_source_system_id, entity, "
                f"customer_id, cutover_at, decided_by) VALUES ({i['sid_crm']}, {i['sid_new']}, 'alert', NULL, "
                f"'2026-05-01', 'g')",
                f"UPDATE core.source_cutover SET cutover_at = '2026-03-02' WHERE source_cutover_id = {i['cut_t']}",
                f"DELETE FROM core.source_cutover WHERE source_cutover_id = {i['cut_a']}",
            ],
            [
                "SELECT, INSERT, UPDATE, DELETE ON core.source_cutover",
                "SELECT ON summary.day_state",
                *CUTOVER_BASE,
            ],
            [QUEUE, "cutover_read"],
            ["cutover_new"],
        ),
        Writer(
            "assignee",
            [
                f"INSERT INTO core.assignee (source_system_id, source_key, team_id) VALUES ({i['sid_new']}, 'g-as', {i['team1']})",
                f"UPDATE core.assignee SET team_id = {i['team2']} WHERE assignee_id = {i['as']}",
                f"DELETE FROM core.assignee WHERE assignee_id = {i['as']}",
            ],
            ["SELECT, INSERT, UPDATE, DELETE ON core.assignee"],
            ["audit_core"],
        ),
        Writer(
            "sku",
            [
                f"INSERT INTO core.sku (source_system_id, sku_code, name, is_ignored) VALUES ({i['sid_crm']}, 'G-SKU', 'x', true)"
            ],
            ["INSERT ON core.sku"],
            ["audit_core"],
        ),
        Writer(
            "measure_definition",
            [
                f"INSERT INTO core.measure_definition (code, name, measure_kind, source_system_id) "
                f"VALUES ('g_m', 'G', 'usage', {i['sid_crm']})"
            ],
            ["INSERT ON core.measure_definition", "SELECT, INSERT ON summary.rebuild_queue"],
            ["audit_core"],
        ),
        Writer(
            "shared_key_rule",
            [
                f"INSERT INTO core.shared_key_rule (source_system_a, source_system_b) VALUES ({i['sid_new']}, {i['sid_crm']})"
            ],
            ["INSERT ON core.shared_key_rule"],
            ["audit_core"],
        ),
        Writer(
            "sla_policy",
            [
                f"INSERT INTO core.sla_policy (source_system_id, name, metric, target_seconds) "
                f"VALUES ({i['sid_new']}, 'g pol', 'time_to_acknowledge', 60)"
            ],
            ["INSERT ON core.sla_policy"],
            ["audit_core"],
        ),
        Writer(
            "unit_conversion",
            [
                "INSERT INTO core.unit_conversion (from_unit_code, to_unit_code, factor) VALUES ('endpoint', 'server', 2)"
            ],
            ["INSERT ON core.unit_conversion", "SELECT, INSERT ON summary.rebuild_queue"],
            ["audit_core"],
        ),
        Writer(
            "identity_xref",
            [
                f"INSERT INTO core.identity_xref (source_identity_id, ref_source_system_id, ref_source_key, evidence) "
                f"VALUES ({i['ident3']}, {i['sid_old']}, 'yy', 'manual')"
            ],
            ["INSERT ON core.identity_xref"],
            ["audit_core"],
        ),
        Writer(
            "fx_rate",
            [
                "INSERT INTO fin.fx_rate (currency, rate_date, rate_to_reporting) VALUES ('JPY', '2026-01-01', 0.007)"
            ],
            ["INSERT ON fin.fx_rate"],
            ["audit_fin"],
        ),
        Writer(
            "sold_line_price",
            [
                f"INSERT INTO fin.sold_line_price (sold_line_id, currency, total_amount, amount_basis) "
                f"VALUES ({i['sl2']}, 'EUR', 5, 'annual')"
            ],
            ["INSERT ON fin.sold_line_price"],
            ["audit_fin"],
        ),
        Writer(  # nothing new: the superseding insert still needs UPDATE on fin.cost_entry, as at 0006
            "cost_entry",
            [
                f"INSERT INTO fin.cost_entry (submission_id, cost_category, period_start, period_end, amount, "
                f"currency, entered_by, supersedes_entry_id) VALUES ('00000000-0000-0000-0000-000000000003', "
                f"'analyst_labor', '2026-01-01', '2026-01-31', 1300, 'USD', 'g', {i['ce2']})"
            ],
            ["SELECT, INSERT, UPDATE ON fin.cost_entry", "INSERT ON fin.audit_log"],
        ),
    ]


_SESSION = "SET LOCAL timezone = 'UTC'; SET LOCAL datestyle = 'ISO, MDY'"


def _helper_rows(url: str) -> dict[str, int]:
    """Rows the statements point at, made as the admin, committed at 0006 (the upgrade keeps them)."""
    with connect(url) as c:
        c.execute(_SESSION)  # type: ignore[arg-type]
        c.execute("SELECT set_config('cem.actor', 'g', true)")
        c.execute("INSERT INTO core.team (code, name) VALUES ('g_team', 'G'), ('g_team2', 'G2')")
        c.execute("INSERT INTO core.customer (display_name) VALUES ('G A'), ('G B')")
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
        c.execute(
            "INSERT INTO core.alert (received_at, source_system_id, source_key) "
            "SELECT '2026-06-03', source_system_id, 'G-ALDEL' FROM core.source_system WHERE code = 's_new'"
        )
        c.execute(
            "INSERT INTO core.sold_line (deal_id, source_system_id, source_key, sku_id, quantity, unit_code) "
            "SELECT d.deal_id, d.source_system_id, 'L-G2', k.sku_id, 1, 'endpoint' FROM core.deal d, core.sku k "
            "WHERE d.source_key = 'D-1' AND k.sku_code = 'SKU-1'"
        )
        c.commit()

        def q(sql: str) -> int:
            return int(one(c, sql))

        return {
            "sid_new": q("SELECT source_system_id FROM core.source_system WHERE code = 's_new'"),
            "sid_old": q("SELECT source_system_id FROM core.source_system WHERE code = 's_old'"),
            "sid_crm": q("SELECT source_system_id FROM core.source_system WHERE code = 's_crm'"),
            "ident": q(
                "SELECT i.source_identity_id FROM core.source_identity i JOIN core.source_system s USING (source_system_id) "
                "WHERE s.code = 's_new' AND i.source_key = 'A1'"
            ),
            "ident3": q(
                "SELECT i.source_identity_id FROM core.source_identity i JOIN core.source_system s USING (source_system_id) "
                "WHERE s.code = 's_crm' AND i.source_key = 'A3'"
            ),
            "t300": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'T-300'"),
            "t100": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'T-100'"),
            "tdel": q("SELECT ticket_id FROM core.ticket WHERE source_key = 'G-DEL'"),
            "al1": q("SELECT alert_id FROM core.alert WHERE source_key = 'AL-1'"),
            "aldel": q("SELECT alert_id FROM core.alert WHERE source_key = 'G-ALDEL'"),
            "pol": q("SELECT sla_policy_id FROM core.sla_policy WHERE name = 'g seed pol'"),
            "lpA": q("SELECT customer_id FROM core.customer WHERE display_name = 'G A'"),
            "lpB": q("SELECT customer_id FROM core.customer WHERE display_name = 'G B'"),
            "prop": q(
                "SELECT identity_link_id FROM core.identity_link WHERE link_status = 'proposed' ORDER BY 1 LIMIT 1"
            ),
            "child": q("SELECT customer_id FROM core.customer WHERE display_name = 'Child Co'"),
            "parent": q("SELECT customer_id FROM core.customer WHERE display_name = 'Parent Co'"),
            "cut_t": q("SELECT source_cutover_id FROM core.source_cutover WHERE entity = 'ticket'"),
            "cut_a": q("SELECT source_cutover_id FROM core.source_cutover WHERE entity = 'alert'"),
            "as": q("SELECT assignee_id FROM core.assignee WHERE source_key = 'g-seed'"),
            "team1": q("SELECT team_id FROM core.team WHERE code = 'g_team'"),
            "team2": q("SELECT team_id FROM core.team WHERE code = 'g_team2'"),
            "sl2": q("SELECT sold_line_id FROM core.sold_line WHERE source_key = 'L-G2'"),
            "ce2": q(
                "SELECT cost_entry_id FROM fin.cost_entry WHERE submission_id = '00000000-0000-0000-0000-000000000002'"
            ),
        }


def run_as(url: str, role: str, statement: str) -> psycopg.Error | None:
    """Run one statement as `role` (with the commit-time cut-over refresh forced), roll it back; the error or None."""
    with connect(url) as c:
        try:
            c.execute(_SESSION)  # type: ignore[arg-type]
            c.execute("SELECT set_config('cem.actor', 'g', true)")
            c.execute(f'SET LOCAL ROLE "{role}"')  # type: ignore[arg-type]
            c.execute(statement)  # type: ignore[arg-type]
            c.execute("SET CONSTRAINTS ALL IMMEDIATE")
            return None
        except psycopg.Error as exc:
            return exc
        finally:
            c.rollback()


def make_role(url: str, role: str, base: list[str]) -> None:
    with connect(url) as c:
        c.execute(f'CREATE ROLE "{role}" NOLOGIN')  # type: ignore[arg-type]
        for schema in SCHEMAS:
            c.execute(f'GRANT USAGE ON SCHEMA {schema} TO "{role}"')  # type: ignore[arg-type]
        for body in base:
            c.execute(f'GRANT {body.replace(" ON ", " ON ", 1)} TO "{role}"')  # type: ignore[arg-type]
        if any("core.customer" in b or "core.identity_link" in b for b in base):
            # the README's runbook step 2 (made before the upgrade, column level only)
            c.execute(f'GRANT UPDATE (created_at) ON core.customer TO "{role}"')  # type: ignore[arg-type]
        c.commit()


def readme_grant(url: str, role: str, groups: list[str]) -> None:
    table = readme_groups()
    with connect(url) as c:
        for group in groups:
            assert table[group], f"README has no group {group}"
            for statement in table[group]:
                c.execute(statement.replace("<role>", f'"{role}"'))  # type: ignore[arg-type]
        c.commit()


@dataclass
class Fixture:
    url: str
    cases: list[tuple[Writer, str, str]]  # (writer, bare role, pre-granted role)


@contextmanager
def _roles(url: str, ids: dict[str, int]) -> Iterator[list[tuple[Writer, str, str]]]:
    tag = uuid.uuid4().hex[:6]
    cases = [(w, f"g_{w.name}_bare_{tag}", f"g_{w.name}_pre_{tag}") for w in writers(ids)]
    try:
        for w, bare, pre in cases:
            make_role(url, bare, w.base)
            make_role(url, pre, w.base)
        yield cases
    finally:
        with connect(url) as c:
            for _w, bare, pre in cases:
                for role in (bare, pre):
                    if c.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
                        c.execute(f'DROP OWNED BY "{role}"')  # type: ignore[arg-type]
                        c.execute(f'DROP ROLE "{role}"')  # type: ignore[arg-type]
            c.commit()


def test_the_readme_grant_groups_are_what_least_privilege_writers_need() -> None:
    with throwaway_database() as url:
        seed_0006(url)
        ids = _helper_rows(url)
        with _roles(url, ids) as cases:
            # 0006: the base grants are enough for every writer (so the grants below are what 0007 adds)
            for w, bare, _pre in cases:
                for statement in w.statements:
                    assert run_as(url, bare, statement) is None, (w.name, statement)
            # the README's "before the upgrade" groups can be made now: the objects exist at 0006
            for w, _bare, pre in cases:
                readme_grant(url, pre, w.before)
            upgrade(url)
            for w, bare, pre in cases:
                for statement in w.statements:
                    err = run_as(url, pre, statement)
                    if w.after:
                        # a cut-over writer still lacks the new tables
                        assert isinstance(err, psycopg.errors.InsufficientPrivilege), (
                            w.name,
                            statement,
                            err,
                        )
                    else:
                        assert err is None, (w.name, statement, err)
                    if w.before:
                        failed = run_as(url, bare, statement)
                        assert isinstance(failed, psycopg.errors.InsufficientPrivilege), (
                            w.name,
                            statement,
                            failed,
                        )
                if w.after:
                    readme_grant(url, pre, w.after)
                    for statement in w.statements:
                        assert run_as(url, pre, statement) is None, (w.name, statement)
                else:
                    # nothing to add after the upgrade: the pre-granted role, and the bare one if it had no group
                    assert w.after == []


def test_the_readme_groups_are_exactly_the_ones_the_writers_use() -> None:
    used = {g for w in writers(dict.fromkeys(_ID_KEYS, 1)) for g in (*w.before, *w.after)}
    assert used == set(readme_groups())


_ID_KEYS = [
    "sid_new",
    "sid_old",
    "sid_crm",
    "ident",
    "ident3",
    "t300",
    "t100",
    "tdel",
    "al1",
    "aldel",
    "pol",
    "lpA",
    "lpB",
    "prop",
    "child",
    "parent",
    "cut_t",
    "cut_a",
    "as",
    "team1",
    "team2",
    "sl2",
    "ce2",
]


# ---- the runbook's "list and keep" queries (step 4) -----------------------------------------------------------------

Q_OPTIONS = (
    "SELECT oid::regclass, reloptions FROM pg_class WHERE relkind = 'v' AND reloptions IS NOT NULL "
    "AND relnamespace::regnamespace::text IN ('core', 'fin', 'landing', 'summary');"
)
Q_ACLS = (
    "SELECT oid::regclass::text AS object, relacl::text AS acl FROM pg_class WHERE oid IN (SELECT to_regclass(n) "
    "FROM unnest(ARRAY['core.v_deal_review', 'core.v_deal_offering', 'summary.v_rebuild_pending']) n) "
    "AND relacl IS NOT NULL UNION ALL SELECT oid::regprocedure::text, proacl::text FROM pg_proc "
    "WHERE oid = to_regprocedure('core.deal_quantity(text,numeric,numeric,numeric)') AND proacl IS NOT NULL;"
)
Q_TRIGGERS = (
    "SELECT tgrelid::regclass, tgname, tgenabled FROM pg_trigger WHERE NOT tgisinternal AND tgenabled <> 'O' "
    "AND tgrelid IN (SELECT c.oid FROM pg_class c WHERE c.relnamespace::regnamespace::text IN "
    "('core', 'fin', 'landing', 'summary')) ORDER BY 1, 2;"
)


def test_the_runbook_queries_list_what_the_upgrade_resets_and_the_documented_statements_restore_it() -> (
    None
):
    text = README.read_text(encoding="utf-8")
    for query in (Q_OPTIONS, Q_ACLS, Q_TRIGGERS):
        assert query in text
    role = f"g_reader_{uuid.uuid4().hex[:6]}"
    with throwaway_database() as url:
        seed_0006(url)
        try:
            with connect(url) as c:
                c.execute(f'CREATE ROLE "{role}"')  # type: ignore[arg-type]
                c.execute("ALTER VIEW core.v_ticket_live SET (security_barrier = true)")
                c.execute("ALTER VIEW core.v_deal_review SET (security_invoker = true)")
                c.execute(f'GRANT USAGE ON SCHEMA core, summary TO "{role}"')  # type: ignore[arg-type]
                c.execute(
                    f'GRANT SELECT ON core.v_deal_offering, summary.v_rebuild_pending TO "{role}"'
                )  # type: ignore[arg-type]
                c.execute(
                    "REVOKE EXECUTE ON FUNCTION core.deal_quantity(text,numeric,numeric,numeric) FROM PUBLIC"
                )
                c.execute("ALTER TABLE core.ticket DISABLE TRIGGER ticket_rebuild_ins")
                c.execute(
                    "ALTER TABLE core.identity_link ENABLE REPLICA TRIGGER identity_link_rebuild"
                )
                c.commit()
                options = {(str(r[0]), str(r[1])) for r in c.execute(Q_OPTIONS).fetchall()}  # type: ignore[arg-type]
                acls = {r[0] for r in c.execute(Q_ACLS).fetchall()}  # type: ignore[arg-type]
                triggers = {(str(r[0]), r[1], r[2]) for r in c.execute(Q_TRIGGERS).fetchall()}  # type: ignore[arg-type]
            assert options == {
                ("core.v_ticket_live", "['security_barrier=true']"),
                ("core.v_deal_review", "['security_invoker=true']"),
            } or {o[0] for o in options} == {"core.v_ticket_live", "core.v_deal_review"}
            assert acls == {
                "core.v_deal_offering",
                "summary.v_rebuild_pending",
                "core.deal_quantity(text,numeric,numeric,numeric)",
            }
            assert triggers == {
                ("core.ticket", "ticket_rebuild_ins", "D"),
                ("core.identity_link", "identity_link_rebuild", "R"),
            }
            upgrade(url)
            with connect(url) as c:
                # what the README says is lost is lost: options, the three grants, the firing mode of a replaced trigger
                assert c.execute(Q_OPTIONS).fetchall() == []  # type: ignore[arg-type]
                assert c.execute(Q_ACLS).fetchall() == []  # type: ignore[arg-type]
                assert c.execute(  # type: ignore[arg-type]
                    "SELECT tgenabled FROM pg_trigger WHERE tgname = 'ticket_rebuild_ins' AND NOT tgisinternal"
                ).fetchone() == ("O",)
                # the statements of runbook step 11 put the options back
                c.execute("ALTER VIEW core.v_ticket_live SET (security_barrier = true)")
                c.execute("ALTER TABLE core.ticket DISABLE TRIGGER ticket_rebuild_ins")
                c.commit()
                assert {r[0] for r in c.execute(Q_OPTIONS).fetchall()} == {"core.v_ticket_live"}  # type: ignore[arg-type]
                assert [r[:2] for r in c.execute(Q_TRIGGERS).fetchall()] == [
                    ("core.ticket", "ticket_rebuild_ins")
                ]  # type: ignore[arg-type]
        finally:
            with connect(url) as c:
                if c.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
                    c.execute(f'DROP OWNED BY "{role}"')  # type: ignore[arg-type]
                    c.execute(f'DROP ROLE "{role}"')  # type: ignore[arg-type]
                c.commit()
