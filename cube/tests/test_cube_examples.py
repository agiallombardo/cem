"""Offline checks of cube/examples/*.json against the models. No database, no Cube server."""

import json
import re
from pathlib import Path

import model_sql as m
import pytest

EXAMPLES = sorted((m.CUBE_DIR / "examples").glob("*.json"))
PLACEHOLDER = re.compile(r"^\$([A-Za-z_]\w*)$")
EXPECTED = {
    "tickets_opened_per_week",
    "open_backlog_by_severity",
    "mean_resolve_time_per_month",
    "ticket_activity_by_source_system",
    "alert_automation_funnel",
    "contract_status_counts",
    "current_overage_by_offering",
    "feed_health_totals",
}


def load(path: Path) -> dict:
    return json.loads(path.read_text())


def placeholders(value) -> set[str]:
    """Names of every `"$name"` string anywhere in `value`."""
    if isinstance(value, str):
        found = PLACEHOLDER.match(value)
        return {found.group(1)} if found else set()
    if isinstance(value, list):
        return set().union(set(), *(placeholders(v) for v in value))
    if isinstance(value, dict):
        return set().union(set(), *(placeholders(v) for v in value.values()))
    return set()


def referenced(query: dict) -> list[str]:
    """Every cube member the query names."""
    names = list(query.get("measures", [])) + list(query.get("dimensions", []))
    names += [t["dimension"] for t in query.get("timeDimensions", [])]
    names += [f["member"] for f in query.get("filters", [])]
    names += list(query.get("order", {}))
    return names


@pytest.fixture(scope="module")
def cubes():
    return m.load_cubes()


def test_the_expected_examples_exist():
    assert {p.stem for p in EXAMPLES} == EXPECTED


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.stem)
def test_shape(path):
    ex = load(path)
    assert {"title", "question", "params", "query"} <= ex.keys()
    for name, spec in ex["params"].items():
        assert spec.keys() == {"type", "description", "required"}, name
        assert spec["type"] in {"integer", "date", "string"}, name
        assert isinstance(spec["required"], bool), name


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.stem)
def test_every_member_exists(path, cubes):
    for ref in referenced(load(path)["query"]):
        cube_name, _, member = ref.partition(".")
        assert cube_name in cubes, f"{ref}: no such cube"
        cube = cubes[cube_name]
        found = {**m.members(cube, "measures"), **m.members(cube, "dimensions")}
        assert member in found, f"{ref}: no such member"
        assert found[member].get("public", True), f"{ref}: member is not public"


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.stem)
def test_time_dimensions_are_time_and_have_a_date_range(path, cubes):
    for td in load(path)["query"].get("timeDimensions", []):
        cube_name, _, member = td["dimension"].partition(".")
        assert m.members(cubes[cube_name], "dimensions")[member]["type"] == "time"
        assert td.get("dateRange"), f"{td['dimension']}: no dateRange"


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.stem)
def test_overage_is_always_sliced_by_unit(path):
    query = load(path)["query"]
    if any(ref.startswith("current_overage.") for ref in referenced(query)):
        assert "current_overage.unit_code" in query.get("dimensions", [])


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.stem)
def test_backlog_is_never_summed_over_days(path):
    query = load(path)["query"]
    backlog = [x for x in query.get("measures", []) if "backlog" in x]
    assert "tickets.backlog_snapshot_total" not in backlog
    if backlog:
        assert backlog == ["tickets.current_open_backlog"]
        assert not query.get("timeDimensions"), "backlog is a snapshot: no time dimension"


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.stem)
def test_parameters_match_placeholders(path):
    ex = load(path)
    assert placeholders(ex["query"]) == set(ex["params"])
