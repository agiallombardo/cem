"""The agent's tools: schemas, Cube query substitution, argument validation, failures."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from cem.agent import a2ui
from cem.agent.cube import CubeClient
from cem.agent.records import RecordsClient
from cem.agent.tools import Toolbox, build_query, cap_for_model, load_examples
from cem.config import Settings

SETTINGS = Settings(
    _env_file=None,
    environment="dev",
    agent_api_url="http://cem.test",
    agent_api_key="read-key-0000000000",
    cube_api_url="http://cube.test",
    cube_api_secret="cube-secret-0000000000",
)
EXAMPLES = load_examples()


def _box(handler: Any = None) -> Toolbox:
    transport = httpx.MockTransport(handler or (lambda r: httpx.Response(200, json={"data": []})))
    return Toolbox(
        RecordsClient(SETTINGS, transport=transport), CubeClient(SETTINGS, transport=transport)
    )


def test_every_tool_is_an_openai_function_and_every_tool_can_be_drawn() -> None:
    box = _box()
    for spec in box.specs():
        fn = spec["function"]
        assert spec["type"] == "function" and fn["name"] and fn["description"]
        assert fn["parameters"]["type"] == "object"
        assert (
            "additionalProperties" in fn["parameters"]
            and not fn["parameters"]["additionalProperties"]
        )
    assert set(box.names) == set(a2ui.RENDERERS)


def test_totals_tools_are_the_example_files() -> None:
    offered = set(EXAMPLES) - {"current_overage_by_offering"}
    assert {n for n in _box().names if n in EXAMPLES} == offered and len(EXAMPLES) == 8
    spec = next(s for s in _box().specs() if s["function"]["name"] == "tickets_opened_per_week")
    params = spec["function"]["parameters"]
    assert set(params["properties"]) == {"from_date", "to_date", "customer_id"}
    assert params["required"] == ["from_date", "to_date"]


def test_an_omitted_optional_parameter_drops_its_filter_and_values_are_substituted() -> None:
    example = EXAMPLES["tickets_opened_per_week"]
    given = {"from_date": "2026-10-01", "to_date": "2026-12-14"}
    query = build_query(example, given)
    assert "filters" not in query
    assert query["timeDimensions"][0]["dateRange"] == ["2026-10-01", "2026-12-14"]
    with_customer = build_query(example, {**given, "customer_id": 42})
    assert with_customer["filters"] == [
        {"member": "tickets.customer_id", "operator": "equals", "values": ["42"]}
    ]
    assert json.dumps(example["query"]).count("$") == 3  # the file itself is untouched


def test_the_toolbox_does_not_offer_current_overage_until_its_table_is_built() -> None:
    """summary.v_current_overage reads customer_offering_daily, which no job builds: the tool would answer
    'nowhere' to every question. The example file stays for Cube."""
    box = _box()
    assert "current_overage_by_offering" in EXAMPLES
    assert "current_overage_by_offering" not in box.names
    assert "current_overage_by_offering" not in {s["function"]["name"] for s in box.specs()}
    assert "current_overage_by_offering" not in a2ui.RENDERERS


def test_overage_keeps_its_fixed_filter_when_the_customer_is_left_out() -> None:
    query = build_query(EXAMPLES["current_overage_by_offering"], {})
    assert [f["member"] for f in query["filters"]] == ["current_overage.overage_quantity"]
    assert "current_overage.unit_code" in query["dimensions"]


async def test_a_totals_call_sends_the_filled_query_to_cube() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"data": [{"tickets.opened_count": "4"}]})

    out = await _box(handler).call(
        "c1",
        "tickets_opened_per_week",
        json.dumps({"from_date": "2026-10-01", "to_date": "2026-12-14", "customer_id": 7}),
    )
    assert out.error is None and out.data == {"rows": [{"tickets.opened_count": "4"}]}
    sent = json.loads(seen[0].url.params["query"])
    assert sent["filters"][0]["values"] == ["7"] and sent["measures"] == ["tickets.opened_count"]


@pytest.mark.parametrize(
    ("name", "arguments", "field"),
    [
        ("tickets_opened_per_week", "{}", "from_date"),
        (
            "tickets_opened_per_week",
            '{"from_date": "2026-13-45", "to_date": "2026-12-14"}',
            "from_date",
        ),
        (
            "tickets_opened_per_week",
            '{"from_date": "x", "to_date": "2026-12-14", "sql": "x"}',
            "sql",
        ),
        ("customer_tickets", '{"customer_id": 0}', "customer_id"),
        ("customer_tickets", '{"customer_id": 1, "limit": 999}', "limit"),
        ("find_customer", '{"key": ""}', "key"),
        ("find_customer", '{"key": "a\\u0000b"}', "key"),
    ],
)
async def test_bad_arguments_name_the_field_and_never_the_value(
    name: str, arguments: str, field: str
) -> None:
    out = await _box().call("c", name, arguments)
    assert out.data is None and out.error is not None
    assert field in out.error and "2026-13-45" not in out.error


async def test_unreadable_arguments_and_unknown_tools_are_errors_not_exceptions() -> None:
    box = _box()
    assert (await box.call("c", "customer_tickets", "{not json")).error == "invalid arguments: body"
    assert (await box.call("c", "drop_everything", "{}")).error == "unknown tool"


async def test_a_failing_read_is_reported_by_class_name_only() -> None:
    out = await _box(lambda r: httpx.Response(500, text="SECRETBODY")).call("c", "feed_health", "")
    assert out.error == "the read failed: RecordsUnavailableError" and out.data is None


def test_lists_sent_to_the_model_are_cut() -> None:
    capped = cap_for_model({"items": list(range(200)), "next_cursor": None})
    assert len(capped["items"]) == 50 and capped["_truncated"] is True
    assert len(cap_for_model(list(range(200)))) == 50
