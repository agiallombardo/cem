"""A2UI output: every component is from the closed list, nothing writes, content stays out."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from cem.agent import a2ui
from cem.agent.a2ui import A2uiError, build_messages, check_components
from cem.agent.tools import Outcome

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
CATALOG = {
    "IdentityRow", "TicketRow", "ContractCard", "OffboardingChecklist", "FeedHealthRow",
    "TicketTrend", "AutomationFunnel", "OverageCard", "StatTile", "DataFreshness",
}  # fmt: skip
ROOT = {"id": "root", "component": "Column", "children": []}

TICKET = {
    "ticket_id": 1, "source_system": "sys", "number": "T-1", "source_key": "k", "norm_class": "incident",
    "norm_status": "new", "source_status": "Open", "norm_severity": "high", "source_severity": "2",
    "origin": "customer", "opened_at": "2026-12-01T00:00:00Z", "is_open": True, "is_audit_mode": False,
    "time_worked_seconds": None, "source_url": "https://s.example/t",
}  # fmt: skip
FEED = {
    "feed_id": 1, "source_system": "sys", "entity": "ticket", "health": "late", "health_reason": "r",
    "last_error": "ERRORTEXT quoting a payload", "overdue_by": "PT2H", "consecutive_failures": 0,
    "reject_ratio_24h": "0.0100", "open_rejected_rows": 0, "owner_team": "ops",
}  # fmt: skip

SAMPLES: dict[str, Any] = {
    "find_customer": [
        {"source_system": "s", "entity_kind": "account", "source_key": "k", "source_name": "Acme",
         "source_status": "Active", "norm_status": "active", "is_live": True, "source_url": "https://s/x",
         "customer_id": 1, "customer_name": "Acme"}
    ],
    "customer_tickets": {"items": [TICKET], "next_cursor": None},
    "customer_contracts": {"items": [
        {"deal_id": 1, "source_system": "s", "deal_ref": "OPP-1", "deal_type": "new",
         "term_start": "2026-01-01", "term_end": None, "contract_status": "in_term",
         "renewal_stage": None, "source_url": "https://s/d"}
    ]},
    "customer_offboarding_gaps": {
        "customer_id": 1, "customer_name": "Acme", "lifecycle_status": "offboarding",
        "offboarded_on": None,
        "gaps": [{"gap_kind": "identity_live", "source_system": "s", "reference": "k",
                  "detail": "Active", "source_url": "https://s/x"}],
    },
    "offboarding_due": {"items": [
        {"customer_id": 2, "customer_name": "Due Co", "lifecycle_status": "active",
         "last_end_date": "2026-11-01", "contract_count": 2}
    ], "next_cursor": None},
    "feed_health": [FEED],
    "late_feeds": [FEED],
    "tickets_opened_per_week": {"rows": [
        {"tickets.activity_date.week": "2026-12-07T00:00:00.000", "tickets.opened_count": "12"}]},
    "open_backlog_by_severity": {"rows": [
        {"tickets.norm_severity": "high", "tickets.current_open_backlog": "5"}]},
    "mean_resolve_time_per_month": {"rows": [
        {"tickets.activity_date.month": "2026-11-01T00:00:00.000",
         "tickets.sum_resolve_seconds": "600", "tickets.resolved_count": "4"},
        {"tickets.activity_date.month": "2026-12-01T00:00:00.000",
         "tickets.sum_resolve_seconds": None, "tickets.resolved_count": "0"}]},
    "ticket_activity_by_source_system": {"rows": [
        {"tickets.activity_date.week": "2026-12-07", "tickets.source_system_id": 1, "tickets.opened_count": "3"},
        {"tickets.activity_date.week": "2026-12-07", "tickets.source_system_id": 2, "tickets.opened_count": "9"}]},
    "alert_automation_funnel": {"rows": [
        {"alerts.received_count": "100", "alerts.routed_to_customer_count": "90",
         "alerts.excluded_by_rule_count": "5", "alerts.closed_by_automation_count": "60",
         "alerts.handed_to_person_count": "25", "alerts.pending_count": "5"}]},
    "contract_status_counts": {"rows": [
        {"contracts.contract_status": "in_term", "contracts.contract_count": "7"}]},
    "current_overage_by_offering": {"rows": [
        {"current_overage.offering_id": 3, "current_overage.unit_code": "endpoint",
         "current_overage.sold_quantity": "100", "current_overage.observed_quantity": "120",
         "current_overage.overage_quantity": "20"}]},
    "feed_health_totals": {"rows": [
        {"feed_health.feed_count": "10", "feed_health.healthy_count": "8",
         "feed_health.late_count": None}]},
}  # fmt: skip


def _surface(tool: str, args: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    out = Outcome("c", tool, args or {}, data=SAMPLES[tool])
    return build_messages([out], now=NOW)


def _components(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return next(m["updateComponents"]["components"] for m in messages if "updateComponents" in m)


def test_every_tool_has_a_sample_and_every_sample_a_renderer() -> None:
    assert set(SAMPLES) == set(a2ui.RENDERERS)


@pytest.mark.parametrize("tool", sorted(SAMPLES))
def test_each_result_becomes_the_three_messages_with_only_catalog_components(tool: str) -> None:
    messages = _surface(tool)
    assert [next(k for k in m if k != "version") for m in messages] == [
        "createSurface", "updateComponents", "updateDataModel",
    ]  # fmt: skip
    ids = {next(v for k, v in m.items() if k != "version")["surfaceId"] for m in messages}
    assert len(ids) == 1
    components = _components(messages)
    names = {c["component"] for c in components}
    assert names <= CATALOG | {"Column", "Text"}
    assert components[0] == {
        "id": "root",
        "component": "Column",
        "children": [c["id"] for c in components[1:]],
    }
    for c in components[1:]:
        for key, value in c.items():
            if key not in ("id", "component", "metric"):
                assert isinstance(value, dict) and value["path"].startswith("/"), (
                    tool,
                    key,
                )  # bound


@pytest.mark.parametrize("tool", sorted(SAMPLES))
def test_no_output_can_write(tool: str) -> None:
    text = json.dumps(_surface(tool))
    for forbidden in (
        "onSendToSales",
        "onConfirm",
        "onDecide",
        "onMap",
        "onSubmit",
        "action",
        "Button",
    ):
        assert forbidden not in text


def test_the_allow_list_refuses_anything_outside_it() -> None:
    def bad(*components: dict[str, Any]) -> None:
        check_components([ROOT, *components])

    for name in ("Button", "TextField", "CustomerHeader", "CostEntryForm", "Modal", "Image"):
        with pytest.raises(A2uiError):
            bad({"id": "x", "component": name})
    with pytest.raises(A2uiError):
        bad({"id": "x", "component": "OverageCard", "onSendToSales": {"event": "send"}})
    with pytest.raises(A2uiError):
        bad({"id": "x", "component": "StatTile", "action": {}})
    with pytest.raises(A2uiError):
        bad(
            {"id": "x", "component": "TicketRow", "description": "free text"}
        )  # no content property
    with pytest.raises(A2uiError):
        check_components([{"id": "x", "component": "Column", "children": []}])  # no root
    with pytest.raises(A2uiError):
        check_components([{"id": "root", "component": "Column", "children": ["gone"]}])
    check_components(
        [
            {**ROOT, "children": ["x"]},
            {"id": "x", "component": "StatTile", "label": "l", "value": 1},
        ]
    )


def test_a_failed_or_unknown_outcome_draws_nothing() -> None:
    failed = Outcome("c", "feed_health", {}, error="the read failed: X")
    unknown = Outcome("c", "something_else", {}, data={})
    assert build_messages([failed, unknown], now=NOW) == []


def test_feed_rows_carry_no_error_text() -> None:
    assert "ERRORTEXT" not in json.dumps(_surface("feed_health"))


def test_ticket_rows_show_states_and_a_link_but_no_content_field() -> None:
    [row] = _surface("customer_tickets")[2]["updateDataModel"]["value"]["rows"]
    assert row["number"] == "T-1" and row["sourceUrl"] == "https://s.example/t"
    assert "timeWorked" not in row  # null is left out, not drawn as 0
    assert set(row) <= a2ui.CEM_COMPONENTS["TicketRow"]


def test_an_open_ended_contract_has_no_term_end() -> None:
    [row] = _surface("customer_contracts")[2]["updateDataModel"]["value"]["rows"]
    assert "termEnd" not in row and row["dealRef"] == "OPP-1"


def test_mean_resolve_is_computed_from_sum_and_count_and_skips_empty_months() -> None:
    data = _surface("mean_resolve_time_per_month")[2]["updateDataModel"]["value"]["trend"]
    assert (
        data["series"] == [{"date": "2026-11-01", "value": 150.0}]
        and data["metric"] == "mean_resolve"
    )


def test_legacy_and_new_systems_are_separate_series() -> None:
    series = _surface("ticket_activity_by_source_system")[2]["updateDataModel"]["value"]["trend"][
        "series"
    ]
    assert {p["sourceSystem"] for p in series} == {"system 1", "system 2"}


def test_overage_always_shows_its_unit_and_has_no_send_action() -> None:
    [row] = _surface("current_overage_by_offering", {"customer_id": 9})[2]["updateDataModel"][
        "value"
    ]["rows"]
    assert row["unit"] == "endpoint" and row["customerName"] == "customer 9"
    assert row["sold"] == 100 and row["observed"] == 120
    card = next(
        c
        for c in _components(_surface("current_overage_by_offering"))
        if c["component"] == "OverageCard"
    )
    assert set(card) <= {"id", "component", *a2ui.CEM_COMPONENTS["OverageCard"]}


def test_summary_surfaces_end_with_a_freshness_footer_and_record_surfaces_do_not() -> None:
    assert _components(_surface("feed_health_totals"))[-1]["component"] == "DataFreshness"
    assert "DataFreshness" not in {
        c["component"] for c in _components(_surface("customer_tickets"))
    }


def test_null_measures_are_left_out_not_drawn_as_zero() -> None:
    tiles = _surface("feed_health_totals")[2]["updateDataModel"]["value"]["stats"]
    assert [t["label"] for t in tiles] == ["Feeds", "Healthy feeds"]


@pytest.mark.parametrize(
    "tool, data",
    [
        ("alert_automation_funnel", {"rows": []}),
        ("alert_automation_funnel", {"rows": [{"alerts.received_count": None}]}),
        ("open_backlog_by_severity", {"rows": []}),
        ("contract_status_counts", {"rows": []}),
        ("feed_health_totals", {"rows": []}),
    ],
)
def test_no_complete_days_is_said_not_drawn_as_zeros(tool: str, data: dict[str, Any]) -> None:
    messages = build_messages([Outcome("c", tool, {}, data=data)], now=NOW)
    components = _components(messages)
    check_components(components)
    assert "AutomationFunnel" not in {c["component"] for c in components}
    assert any(c["component"] == "Text" and "No complete days" in c["text"] for c in components)
    assert "funnel" not in messages[2]["updateDataModel"]["value"]


def test_a_funnel_measure_that_is_null_stays_out_not_zero() -> None:
    row = {"alerts.received_count": "7", "alerts.pending_count": None}
    messages = build_messages(
        [Outcome("c", "alert_automation_funnel", {}, data={"rows": [row]})], now=NOW
    )
    assert messages[2]["updateDataModel"]["value"]["funnel"]["received"] == 7
    assert "pending" not in messages[2]["updateDataModel"]["value"]["funnel"]
