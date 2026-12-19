"""Each measure's SQL against its view's own aggregate. Needs CEM_TEST_DATABASE_URL; skipped otherwise.

The measure SQL is produced by model_sql's renderer, not by Cube: no Cube server loads these models here.
"""

import re
import uuid
from datetime import date
from decimal import Decimal

import model_sql as m
import pytest

CUBES = m.load_cubes()
D1, D2, D3 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)


def one(db, sql, params=None):
    return db.execute(sql, params).fetchone()


def measure(db, cube, name, where="TRUE"):
    return one(db, m.measure_query(CUBES[cube], [name], where))[0]


def insert(db, table, returning=None, **values):
    sql = f"INSERT INTO {table} ({', '.join(values)}) VALUES ({', '.join(['%s'] * len(values))})"
    if returning:
        return one(db, f"{sql} RETURNING {returning}", list(values.values()))[0]
    db.execute(sql, list(values.values()))


def link(db, identity, customer, valid_from="2025-01-01T00:00:00+00:00"):
    return insert(
        db,
        "core.identity_link",
        "identity_link_id",
        source_identity_id=identity,
        customer_id=customer,
        match_method="manual",
        confidence=1,
        link_status="confirmed",
        decided_by="test",
        valid_from=valid_from,
    )


@pytest.fixture
def world(db):
    """Two identities: one linked to customer a (with a 25% allocation to c), one linked to c."""
    system = insert(
        db,
        "core.source_system",
        "source_system_id",
        code="cube_test",
        name="Cube test",
        domain="ticketing",
    )
    a, b, c = (insert(db, "core.customer", "customer_id", display_name=n) for n in "abc")
    i1, i2 = (
        insert(
            db, "core.source_identity", "source_identity_id", source_system_id=system, source_key=k
        )
        for k in ("i1", "i2")
    )
    link_id = link(db, i1, a)
    link(db, i2, c)
    insert(
        db,
        "core.identity_allocation",
        source_identity_id=i1,
        customer_id=c,
        share=Decimal("0.25"),
        valid_from=date(2025, 1, 1),
        decided_by="test",
    )
    for day, identity, backlog in (
        (D1, i1, 4),
        (D2, i1, 8),
        (D3, i1, 40),
        (D1, i2, 1),
        (D2, i2, 3),
    ):
        insert(
            db,
            "summary.ticket_daily",
            activity_date=day,
            source_system_id=system,
            source_identity_id=identity,
            norm_class="incident",
            norm_severity="high",
            opened_count=4,
            top_level_opened_count=3,
            resolved_count=2,
            closed_count=1,
            open_backlog_count=backlog,
            reopened_count=1,
            sla_met_count=3,
            sla_missed_count=1,
            sum_ack_seconds=40,
            sum_first_response_seconds=80,
            sum_resolve_seconds=400,
            sum_time_worked_seconds=120,
            audit_mode_opened_count=2,
        )
        insert(
            db,
            "summary.alert_daily",
            activity_date=day,
            source_system_id=system,
            source_identity_id=identity,
            norm_severity="high",
            received_count=8,
            routed_to_customer_count=1,
            excluded_by_rule_count=1,
            closed_by_automation_count=4,
            handed_to_person_count=1,
            pending_count=1,
            sum_to_disposition_ms=500,
        )
    for table in ("ticket_daily", "alert_daily"):
        insert(db, "summary.day_state", summary_table=table, day=D1, status="complete")
        insert(db, "summary.day_state", summary_table=table, day=D2, status="complete")
        insert(db, "summary.day_state", summary_table=table, day=D3, status="building")
    return {"system": system, "a": a, "b": b, "c": c, "i1": i1, "i2": i2, "link": link_id}


# Seeded value per rollup row. Complete days are D1 and D2; D3 is still building.
TICKET_ROW = {
    "opened_count": 4,
    "top_level_opened_count": 3,
    "resolved_count": 2,
    "closed_count": 1,
    "reopened_count": 1,
    "sla_met_count": 3,
    "sla_missed_count": 1,
    "audit_mode_opened_count": 2,
    "sum_ack_seconds": 40,
    "sum_first_response_seconds": 80,
    "sum_resolve_seconds": 400,
    "sum_time_worked_seconds": 120,
}
ALERT_ROW = {
    "received_count": 8,
    "routed_to_customer_count": 1,
    "excluded_by_rule_count": 1,
    "closed_by_automation_count": 4,
    "handed_to_person_count": 1,
    "pending_count": 1,
    "sum_to_disposition_ms": 500,
}


@pytest.mark.parametrize("cube,row", [("tickets", TICKET_ROW), ("alerts", ALERT_ROW)])
def test_additive_measures(db, world, cube, row):
    view = m.relation(CUBES[cube])
    names = [
        n
        for n, x in m.members(CUBES[cube], "measures").items()
        if x["type"] == "sum" and "filters" not in x and x.get("public", True)
    ]
    assert set(names) == set(row)
    # rollup rows (in whole-identity units) each filter selects: two identities x two complete days,
    # with a 25% allocation of the first identity to c.
    selections = [
        ("TRUE", 4),
        (f"c.customer_id = {world['a']}", 1.5),
        (f"c.customer_id = {world['c']}", 2.5),
        ("c.activity_date = '2026-12-01'", 2),
        ("c.activity_date = '2026-12-03'", None),
    ]
    for where, rows in selections:
        for name in names:
            got = measure(db, cube, name, where)
            if rows is None:
                assert got is None, (name, where)
                continue
            assert float(got) == row[name] * rows, (name, where)
            assert (
                got
                == one(
                    db,
                    f"SELECT sum(c.{name}) FROM {view} c WHERE ({where}) "
                    "AND c.activity_date <= '2026-12-02'",
                )[0]
            )


def test_allocation_splits_without_changing_the_total(db, world):
    assert measure(db, "tickets", "opened_count") == 16
    assert (
        measure(db, "tickets", "opened_count", f"c.customer_id = {world['a']}") == 6
    )  # 2 days x 4 x 0.75


def test_ratios(db, world):
    assert float(measure(db, "tickets", "sla_met_ratio")) == pytest.approx(0.75)
    assert float(measure(db, "alerts", "automation_closed_ratio")) == pytest.approx(0.5)


def test_backlog_is_the_latest_complete_day_not_a_sum(db, world):
    assert measure(db, "tickets", "current_open_backlog") == 11  # D2: 8 + 3; D3 is still building
    name = "average_open_backlog_over_days_with_rows"
    assert float(measure(db, "tickets", name)) == pytest.approx((5 + 11) / 2)
    assert float(measure(db, "tickets", name, f"c.customer_id = {world['a']}")) == pytest.approx(
        (3 + 6) / 2
    )


def test_identity_link_correction_moves_the_numbers_without_rebuild(db, world):
    for_a = f"c.customer_id = {world['a']}"
    for_b = f"c.customer_id = {world['b']}"
    assert measure(db, "tickets", "opened_count", for_a) == 6
    assert measure(db, "alerts", "received_count", for_a) == 12
    assert measure(db, "tickets", "opened_count", for_b) is None
    keys = {n: one(db, CUBES[n]["refresh_key"]["sql"]) for n in ("tickets", "alerts", "contracts")}

    # One queue row per identity and transaction: the test is one transaction, so mark the seed's
    # rows processed, as the rollup job would, before making the change.
    db.execute("UPDATE summary.rebuild_queue SET processed_at = now() WHERE processed_at IS NULL")
    db.execute(
        "UPDATE core.identity_link SET valid_to = now() WHERE identity_link_id = %s",
        [world["link"]],
    )
    link(db, world["i1"], world["b"], valid_from=one(db, "SELECT now()")[0])

    assert measure(db, "tickets", "opened_count", for_a) is None
    assert measure(db, "tickets", "opened_count", for_b) == 6
    assert measure(db, "alerts", "received_count", for_b) == 12
    for name, before in keys.items():  # the queued rebuild changes the refresh key
        assert one(db, CUBES[name]["refresh_key"]["sql"]) != before, name


def test_current_overage_uses_only_the_latest_complete_snapshot(db, world):
    from tests.integration.conftest import load_example_seeds

    load_example_seeds(db)  # the unit `endpoint` is an example row, not a baseline row
    for day, observed, status in ((D1, 90, "complete"), (D2, 15, "complete"), (D3, 70, "building")):
        insert(
            db,
            "summary.customer_offering_daily",
            snapshot_date=day,
            customer_id=world["a"],
            rollup_level="family",
            unit_code="endpoint",
            sold_quantity=10,
            observed_quantity=observed,
        )
        insert(
            db, "summary.day_state", summary_table="customer_offering_daily", day=day, status=status
        )
    for name in ("sold_quantity", "observed_quantity", "overage_quantity"):
        expected = one(db, f"SELECT sum({name}) FROM summary.v_current_overage")[0]
        assert measure(db, "current_overage", name) == expected
    assert measure(db, "current_overage", "overage_quantity") == 5
    assert float(measure(db, "current_overage", "overage_ratio")) == pytest.approx(0.5)
    assert measure(db, "current_overage", "overage_customer_count") == 1


def seed_contracts(db, world):
    family = insert(db, "core.product_family", "product_family_id", code="f", name="F")
    offering = insert(
        db, "core.offering", "offering_id", product_family_id=family, code="o", name="O"
    )
    sku = insert(db, "core.sku", "sku_id", source_system_id=world["system"], sku_code="s")
    insert(
        db,
        "core.sku_offering_map",
        sku_id=sku,
        offering_id=offering,
        quantity_rule="inherit",
        decided_by="test",
    )
    for key, identity, end in (
        ("live", world["i1"], date(2999, 1, 1)),
        ("old", world["i2"], date(2025, 6, 1)),
    ):
        deal = insert(
            db,
            "core.deal",
            "deal_id",
            source_system_id=world["system"],
            source_key=key,
            source_identity_id=identity,
            deal_type="new",
            norm_stage="won",
        )
        insert(
            db,
            "core.sold_line",
            deal_id=deal,
            source_system_id=world["system"],
            source_key=key,
            sku_id=sku,
            quantity=10,
            start_date=date(2025, 1, 1),
            end_date=end,
        )


def test_contract_counts_match_the_view(db, world):
    seed_contracts(db, world)
    expected = dict(
        db.execute(
            "SELECT contract_status, count(*) FROM core.v_contract GROUP BY contract_status"
        ).fetchall()
    )
    assert expected == {"in_term": 1, "lapsed_no_renewal": 1}
    assert measure(db, "contracts", "contract_count") == 2
    assert measure(db, "contracts", "in_term_count") == expected["in_term"]
    assert measure(db, "contracts", "lapsed_no_renewal_count") == expected["lapsed_no_renewal"]
    assert measure(db, "contracts", "out_of_compliance_count") == 0
    assert measure(db, "contracts", "family_count") == 2


def test_feed_health_measures_match_the_views(db, seed_feed):
    system, _ = seed_feed("cube_feed", "account")
    seed_feed("cube_feed", "ticket")
    insert(
        db,
        "landing.load_batch",
        source_system_id=system,
        entity="account",
        load_kind="delta",
        status="succeeded",
        finished_at=one(db, "SELECT now()")[0],
        rows_received=200,
        rows_rejected=1,
    )
    total, healthy, received, rejected = one(
        db,
        "SELECT count(*), count(*) FILTER (WHERE health = 'healthy'), sum(rows_received_24h), "
        "sum(rows_rejected_24h) FROM landing.v_feed_health",
    )
    assert measure(db, "feed_health", "feed_count") == total == 2
    assert measure(db, "feed_health", "healthy_count") == healthy == 1
    assert measure(db, "feed_health", "rows_received_24h") == received
    assert float(measure(db, "feed_health", "reject_ratio_24h")) == pytest.approx(
        float(rejected / received)
    )
    late = one(db, "SELECT count(*) FROM landing.v_late_feed")[0]
    assert measure(db, "late_feed", "late_feed_count") == late == 1


def test_refresh_keys_run(db, world):
    for name in ("tickets", "alerts"):
        day, _, rebuild = one(db, CUBES[name]["refresh_key"]["sql"])
        assert day == D2 and rebuild is not None
    assert one(db, CUBES["contracts"]["refresh_key"]["sql"])[0] is not None
    one(db, CUBES["current_overage"]["refresh_key"]["sql"])


def test_readme_role_can_run_every_cube(db, world):
    """The README's role SQL, run as written (role renamed), is enough for every query."""
    seed_contracts(db, world)
    readme = (m.CUBE_DIR / "README.md").read_text()
    role = (
        f"cem_cube_test_{uuid.uuid4().hex[:8]}"  # roles are cluster-wide; rolled back with the test
    )
    script = re.search(r"```sql\n(.*?)```", readme, re.S).group(1).replace("cem_cube", role)
    for statement in filter(str.strip, script.split(";")):
        db.execute(statement)
    db.execute(f"GRANT {role} TO CURRENT_USER WITH SET TRUE")
    db.execute(f"SET LOCAL ROLE {role}")
    for cube in CUBES.values():
        db.execute(m.measure_query(cube, list(m.members(cube, "measures")))).fetchall()
        if "refresh_key" in cube:
            db.execute(cube["refresh_key"]["sql"]).fetchall()
    db.execute("RESET ROLE")
