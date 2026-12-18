"""Static checks of the Cube models against the migrations' DDL. No database, no Cube server."""

import json
import os
import re
import shutil
import subprocess

import model_sql as m
import pytest
import sqlglot
from sqlglot import exp

CUBES = {
    "tickets": "summary.v_ticket_daily_allocated",
    "alerts": "summary.v_alert_daily_allocated",
    "contracts": "core.v_contract",
    "current_overage": "summary.v_current_overage",
    "feed_health": "landing.v_feed_health",
    "late_feed": "landing.v_late_feed",
}
LANDING_ALLOWED = {"landing.v_feed_health", "landing.v_late_feed", "landing.v_feed_run_daily"}
ALLOWED = set(CUBES.values()) | LANDING_ALLOWED | {"summary.day_state", "summary.rebuild_queue"}
VIEW_ROLLUPS = {
    "tickets": "ticket_daily",
    "alerts": "alert_daily",
    "current_overage": "customer_offering_daily",
}
NOT_COUNTS = {
    "ticket_daily_id",
    "alert_daily_id",
    "activity_date",
    "source_system_id",
    "source_identity_id",
    "offering_id",
    "norm_class",
    "norm_severity",
    "customer_id",
    "share",
}


@pytest.fixture(scope="module")
def cubes():
    return m.load_cubes()


def sql_strings(cube):
    """(where, sql) for every SQL string a cube declares, except refresh_key."""
    for kind in ("dimensions", "measures"):
        for member in cube.get(kind) or []:
            if "sql" in member:
                yield f"{cube['name']}.{member['name']}", member["sql"]
            for f in member.get("filters", []):
                yield f"{cube['name']}.{member['name']} filter", f["sql"]


def check_columns(sql, relation):
    """Every column in `sql` is qualified and exists; return the relations it reads."""
    tree = sqlglot.parse_one(sql, read="postgres")
    tables = {t.alias_or_name: f"{t.db}.{t.name}" for t in tree.find_all(exp.Table)}
    tables[m.ALIAS] = relation
    inner = {a for a in tables if a != m.ALIAS}
    for column in tree.find_all(exp.Column):
        qualifier = column.table
        if not qualifier:
            # bare columns are only allowed inside a subquery with a single source
            assert column.find_ancestor(exp.Select) is not None and len(inner) == 1, (
                f"unqualified column {column.name!r} in: {sql}"
            )
            qualifier = next(iter(inner))
        assert qualifier in tables, f"unknown alias {qualifier!r} in: {sql}"
        assert column.name in m.columns(tables[qualifier]), (
            f"{tables[qualifier]} has no column {column.name!r}: {sql}"
        )
    return {tables[a] for a in inner}


def relations_used(cubes):
    used = set()
    for cube in cubes.values():
        relation = m.relation(cube)
        used.add(relation)
        if "sql" in cube:
            used |= {
                f"{t.db}.{t.name}"
                for t in sqlglot.parse_one(cube["sql"], read="postgres").find_all(exp.Table)
            }
        for _, sql in sql_strings(cube):
            used |= check_columns(m.render_sql(cube, sql), relation)
        if "refresh_key" in cube:
            tree = sqlglot.parse_one(cube["refresh_key"]["sql"], read="postgres")
            used |= {f"{t.db}.{t.name}" for t in tree.find_all(exp.Table)}
    return used


def test_ddl_catalog_reads_views():
    assert "received_count" in m.columns("summary.v_alert_daily_allocated")
    assert "overage_quantity" in m.columns("summary.v_current_overage")  # via d.*
    late = m.columns("landing.v_late_feed")
    assert {"health", "overdue_by", "open_rejected_rows"} <= set(late)  # via h.*
    assert "day" in m.columns("summary.day_state")
    with pytest.raises(KeyError):
        m.columns("summary.v_nope")


def test_ddl_catalog_follows_the_migrations():
    assert "queued_xid" in m.columns("summary.rebuild_queue")  # ADD COLUMN in 0008
    assert m.columns("core.v_ticket_chain_head")  # new in 0008
    with pytest.raises(KeyError):
        m.columns("core.v_cutover_identity")  # dropped in 0008


def test_expected_cubes_and_sources(cubes):
    assert {name: m.relation(c) for name, c in cubes.items()} == CUBES


def test_column_checker_rejects_typos(cubes):
    with pytest.raises(AssertionError):
        check_columns("sum(c.opened_cont)", "summary.v_ticket_daily_allocated")
    with pytest.raises(AssertionError):
        check_columns("sum(opened_count)", "summary.v_ticket_daily_allocated")
    with pytest.raises(AssertionError):
        check_columns("c.a = (SELECT max(dya) FROM summary.day_state)", "summary.day_state")


def test_every_column_exists_and_only_allowed_relations_are_read(cubes):
    used = relations_used(cubes)
    assert used <= ALLOWED, used - ALLOWED


def test_every_measure_renders_and_parses(cubes):
    for cube in cubes.values():
        for name in m.members(cube, "measures"):
            sqlglot.parse_one(m.measure_query(cube, [name]), read="postgres")
            check_columns(m.render_measure(cube, name), m.relation(cube))


@pytest.mark.parametrize("name", ["tickets", "alerts"])
def test_every_view_count_column_has_a_measure(cubes, name):
    cube = cubes[name]
    counts = set(m.columns(m.relation(cube))) - NOT_COUNTS - {"open_backlog_count"}
    measures = m.members(cube, "measures")
    for column in counts:
        assert measures[column] == {**measures[column], "type": "sum", "sql": "{CUBE}." + column}
        assert "filters" not in measures[column]


def test_open_backlog_is_never_summed_across_days(cubes):
    measures = m.members(cubes["tickets"], "measures")
    assert "open_backlog_count" not in measures
    assert "average_daily_open_backlog" not in measures
    summing = {n for n, x in measures.items() if "open_backlog_count" in str(x.get("sql", ""))}
    assert summing == {"current_open_backlog", "backlog_snapshot_total"}
    assert "max(day)" in str(measures["current_open_backlog"]["filters"])
    assert measures["backlog_snapshot_total"]["public"] is False
    assert measures["backlog_day_count"]["type"] == "count_distinct"
    average = measures["average_open_backlog_over_days_with_rows"]
    assert "not counted" in average["description"]


@pytest.mark.parametrize("name", ["tickets", "alerts"])
def test_daily_cubes_include_only_complete_days(cubes, name):
    cube = cubes[name]
    assert "sql_table" not in cube
    tree = sqlglot.parse_one(cube["sql"], read="postgres")
    exists = tree.args["where"].this
    assert isinstance(exists, exp.Exists)
    condition = exists.sql(dialect="postgres")
    assert (
        f"summary_table = '{VIEW_ROLLUPS[name]}'" in condition
        and "status = 'complete'" in condition
    )
    assert "ds.day = v.activity_date" in condition
    for member in cube["measures"]:  # no measure repeats the completeness filter
        assert "ds.status" not in str(member.get("filters", "")), member["name"]


def test_ratios_are_ratios_of_sums(cubes):
    for cube in cubes.values():
        for name, measure in m.members(cube, "measures").items():
            assert measure["type"] != "avg", f"{cube['name']}.{name}"
            sql = str(measure.get("sql", ""))
            assert "ratio_24h" not in sql and "{CUBE}.share" not in sql, f"{cube['name']}.{name}"
            if name.endswith("_ratio") or name.startswith("average_"):
                assert measure["type"] == "number" and "NULLIF" in sql, f"{cube['name']}.{name}"


def test_current_overage_has_no_time_series(cubes):
    cube = cubes["current_overage"]
    assert m.relation(cube) == "summary.v_current_overage"
    assert "unit_code" in m.members(cube, "dimensions")
    for name in ("sold_quantity", "observed_quantity", "overage_quantity"):
        assert "unit_code" in m.members(cube, "measures")[name]["description"]


def test_no_pre_aggregations(cubes):
    for cube in cubes.values():
        assert "pre_aggregations" not in cube and "preAggregations" not in cube


def test_refresh_keys(cubes):
    day_state = m.ddl()[m.ddl().index("CREATE TABLE summary.day_state") :]
    checks = re.search(r"status\s+text NOT NULL CHECK \(status IN \(([^)]*)\)", day_state)
    assert "'complete'" in checks.group(1)
    for name in ("tickets", "alerts", "contracts", "current_overage"):
        sql = cubes[name]["refresh_key"]["sql"]
        assert "max(rebuild_id)" in sql, name
        tree = sqlglot.parse_one(sql, read="postgres")
        tables = {f"{t.db}.{t.name}" for t in tree.find_all(exp.Table)}
        known = set().union(*(m.columns(t) for t in tables))
        assert {c.name for c in tree.find_all(exp.Column)} <= known, name
        if name == "contracts":  # contract status also turns with the date
            assert tables == {"summary.rebuild_queue"} and "CURRENT_DATE" in sql
            continue
        assert tables == {"summary.rebuild_queue", "summary.day_state"}
        assert "max(day)" in sql
        assert f"summary_table = '{VIEW_ROLLUPS[name]}'" in sql and "status = 'complete'" in sql


def test_only_known_keys_and_types(cubes):
    cube_keys = {"name", "sql_table", "sql", "refresh_key", "dimensions", "measures"}
    keys = {
        "dimensions": {"name", "sql", "type", "primary_key", "public", "title", "description"},
        "measures": {"name", "sql", "type", "filters", "public", "title", "description"},
    }
    types = {
        "dimensions": {"string", "number", "boolean", "time", "geo"},
        "measures": {"count", "count_distinct", "sum", "min", "max", "number"},
    }
    for cube in cubes.values():
        assert set(cube) <= cube_keys, cube["name"]
        assert set(cube.get("refresh_key", {"sql": ""})) == {"sql"}
        for kind in keys:
            for member in cube[kind]:
                where = f"{cube['name']}.{member.get('name')}"
                assert set(member) <= keys[kind], where
                assert member["type"] in types[kind], where
                if kind == "dimensions":
                    assert member["sql"], where


def test_last_success_rows_meaning_is_documented(cubes):
    measure = m.members(cubes["feed_health"], "measures")["last_success_rows_received"]
    assert "last successful run" in measure["description"]


def config_files():
    return [
        p
        for p in m.CUBE_DIR.rglob("*")
        if p.is_file()
        and "tests" not in p.relative_to(m.CUBE_DIR).parts
        and "__pycache__" not in p.parts
    ]


def test_no_forbidden_objects_named():
    for path in config_files():
        if path.name == "README.md":
            continue
        text = path.read_text().lower()
        for word in ("dlt_raw", "source_record", "rejected_row", "load_batch", "source_cursor"):
            assert not re.search(rf"\b{word}\b", text), f"{word} in {path}"


def test_no_hardcoded_database_type_or_credentials():
    types = r"postgres|duckdb|mysql|mariadb|bigquery|snowflake|redshift|sqlite|mssql|clickhouse|databricks"
    for path in config_files():
        text = path.read_text()
        if path.name != "README.md":
            assert not re.search(types, text, re.I), f"database type named in {path}"
        assert not re.search(r"\w+://[^\s/]*:[^\s/]*@", text), f"DSN with credentials in {path}"
        assert not re.search(r"CUBEJS_(DB_\w+|API_SECRET)\s*[=:]\s*['\"]?[\w/.]", text), (
            f"hardcoded setting in {path}"
        )
        assert not path.name.startswith(".env"), path


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_cube_js_requires_db_type_with_no_default():
    env = {"PATH": os.environ["PATH"]}
    command = ["node", "-e", f"require({str(m.CUBE_DIR / 'cube.js')!r})"]
    missing = subprocess.run(command, env=env, capture_output=True, text=True)
    assert missing.returncode != 0 and "CUBEJS_DB_TYPE" in missing.stderr
    given = subprocess.run(
        command, env={**env, "CUBEJS_DB_TYPE": "anything"}, capture_output=True, text=True
    )
    assert given.returncode == 0, given.stderr


def test_privilege_walk_follows_functions_behind_views():
    select, schemas = m.required_privileges({"core.v_contract"})
    assert select == {
        "core.v_contract",
        "core.sold_line",
        "core.deal",
        "core.sku",
        "core.v_sku_chain",
        "core.sku_offering_map",
        "core.offering",
        "core.unit_conversion",
    }
    assert schemas == {"core"}
    assert m.required_privileges({"summary.v_current_overage"}) == (
        {"summary.v_current_overage"},
        {"summary"},
    )


def test_readme_grants_exactly_what_the_role_needs(cubes):
    readme = (m.CUBE_DIR / "README.md").read_text()
    select, schemas = m.required_privileges(relations_used(cubes))
    granted = re.search(r"GRANT SELECT ON\s+(.*?)\s+TO cem_cube;", readme, re.S)
    assert {g.strip() for g in granted.group(1).split(",")} == select
    usage = re.search(r"GRANT USAGE ON SCHEMA\s+(.*?)\s+TO cem_cube;", readme)
    assert {g.strip() for g in usage.group(1).split(",")} == schemas


def test_cube_js_pins_the_query_time_zone():
    assert re.search(r"queryRewrite:.*timezone: 'UTC'", (m.CUBE_DIR / "cube.js").read_text())


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_query_rewrite_keeps_the_rest_of_the_query():
    script = (
        f"const c = require({str(m.CUBE_DIR / 'cube.js')!r});"
        "process.stdout.write(JSON.stringify(c.queryRewrite("
        "{measures: ['tickets.opened_count'], limit: 5, timezone: 'America/Chicago'}, {})))"
    )
    run = subprocess.run(
        ["node", "-e", script],
        env={"PATH": os.environ["PATH"], "CUBEJS_DB_TYPE": "x"},
        capture_output=True,
        text=True,
    )
    assert run.returncode == 0, run.stderr
    assert json.loads(run.stdout) == {
        "measures": ["tickets.opened_count"],
        "limit": 5,
        "timezone": "UTC",
    }
