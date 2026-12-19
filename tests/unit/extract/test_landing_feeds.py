"""The landing-only feeds: Salesforce opportunity, opportunity line and product; ServiceNow alert,
security incident and MSS case. HTTP is mocked through ``test_sources``' fake transport."""

# ruff: noqa: F811 - the imported fixtures are requested by name

import re
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from cem.ingestion.extract import REJECT_COLUMN, FeedConfig, http, servicenow
from cem.ingestion.extract.feeds import (
    SALESFORCE_OPPORTUNITY,
    SALESFORCE_OPPORTUNITY_LINE,
    SALESFORCE_PRODUCT,
    SERVICENOW_ALERT,
    SERVICENOW_MSS_CASE,
    SERVICENOW_SECURITY_INCIDENT,
    SERVICENOW_TICKET,
)
from cem.ingestion.extract.salesforce import (
    salesforce_opportunities,
    salesforce_opportunity_lines,
    salesforce_products,
)
from cem.ingestion.extract.servicenow import (
    servicenow_alerts,
    servicenow_mss_cases,
    servicenow_security_incidents,
    servicenow_tickets,
)
from cem.ingestion.extract.staging import _SOURCES
from cem.ingestion.extract.transform import to_row
from cem.ingestion.registry import get_loader, load_sources
from tests.unit.extract.test_sources import (  # noqa: F401 - env_only_dlt_lookup is autouse
    env_only_dlt_lookup,
    qs,
    session_with,
    sf_env,
    sn_env,
)
from tests.unit.test_staged_loader import FakeStaging, ctx
from tests.unit.test_staged_loader import loader as staged_loader

ID18 = "001000000000001AAA"
STAMP = "2026-12-01T10:00:00.000+0000"
SN_STAMP = "2026-12-01 10:00:00"

NEW_FEEDS = [
    SALESFORCE_OPPORTUNITY,
    SALESFORCE_OPPORTUNITY_LINE,
    SALESFORCE_PRODUCT,
    SERVICENOW_ALERT,
    SERVICENOW_SECURITY_INCIDENT,
    SERVICENOW_MSS_CASE,
]

SF_RECORDS: dict[str, dict[str, Any]] = {
    "opportunity": {
        "Id": "006000000000001",
        "AccountId": ID18,
        "Type": "New Business",
        "StageName": "Prospecting",
        "IsClosed": False,
        "IsWon": False,
        "CloseDate": "2027-01-31",
        "SystemModstamp": STAMP,
        "Name": "Deal for Jane Doe",
        "Amount": 100.0,
        "OwnerId": "005000000000001AAA",
        "Description": "secret",
    },
    "opportunity_line": {
        "Id": "00k000000000001",
        "OpportunityId": "006000000000001",
        "Product2Id": "01t000000000001",
        "Quantity": 2.0,
        "ServiceDate": "2027-02-01",
        "SystemModstamp": STAMP,
        "UnitPrice": 5.0,
        "Description": "secret",
    },
    "product": {
        "Id": "01t000000000001",
        "Name": "Managed Firewall",
        "ProductCode": "MFW-1",
        "Family": "Security",
        "IsActive": True,
        "SystemModstamp": STAMP,
        "Description": "secret",
    },
}

SF_FEEDS = [
    (salesforce_opportunities, SALESFORCE_OPPORTUNITY, "Opportunity"),
    (salesforce_opportunity_lines, SALESFORCE_OPPORTUNITY_LINE, "OpportunityLineItem"),
    (salesforce_products, SALESFORCE_PRODUCT, "Product2"),
]

SN_RECORD = {
    "sys_id": "a1",
    "number": "X001",
    "state": "Open",
    "severity": "1",
    "priority": "2",
    "source": "Monitor",
    "incident": "inc1",
    "cmdb_ci": "ci1",
    "initial_remote_time": SN_STAMP,
    "closed_at": "",
    "opened_at": SN_STAMP,
    "resolved_at": "",
    "company": "comp1",
    "sys_class_name": "sn_si_incident",
    "sys_updated_on": SN_STAMP,
    "short_description": "secret",
    "node": "host-1",
}

SN_FEEDS = [
    (servicenow_alerts, SERVICENOW_ALERT, "em_alert"),
    (servicenow_security_incidents, SERVICENOW_SECURITY_INCIDENT, "sn_si_incident"),
    (servicenow_mss_cases, SERVICENOW_MSS_CASE, "sn_customerservice_case"),
]


def one_row_pages(record: dict[str, Any]) -> tuple[Any, ...]:
    """One row, then the two empty group queries and the empty next query (each counted once)."""
    empty = (200, {}, {"result": []})
    return ((200, {"X-Total-Count": "1"}, {"result": [record]}), *([empty] * 4))


@pytest.mark.parametrize("cfg", NEW_FEEDS, ids=lambda c: c.entity)
def test_new_feeds_hold_metadata_only_and_are_landing_only(cfg: FeedConfig) -> None:
    banned = re.compile(
        r"descr|comment|note|email|mail|phone|caller|assign|contact|name_of|user|address"
        r"|owner|amount|price|node|resource|message|host",
        re.I,
    )
    assert set(cfg.column_types) == set(cfg.allow)
    assert {cfg.key_field, cfg.updated_at_field} <= set(cfg.allow)
    typed = set(cfg.sf_id_fields) | set(cfg.local_time_fields) | set(cfg.date_fields)
    assert typed <= set(cfg.allow)
    for name in cfg.allow:
        assert name == "source_name" or not banned.search(name), name
        if name.endswith("_at"):
            assert cfg.column_types[name] == "timestamp", name
    # only the product catalog name is a name
    assert ("source_name" in cfg.allow) == (cfg.entity == "product")
    assert (cfg.source, cfg.entity) in _SOURCES
    load_sources()
    loader = get_loader(cfg.source, cfg.entity)
    assert loader.role is None
    assert loader.feed is cfg
    assert loader.load_kind == ("full_compare" if cfg.source == "salesforce" else "delta")


@pytest.mark.parametrize("source, cfg, sobject", SF_FEEDS, ids=lambda v: getattr(v, "entity", ""))
def test_salesforce_soql_and_allow_list(sf_env, source: Any, cfg: FeedConfig, sobject: str) -> None:
    record = {"attributes": {"type": sobject}, **SF_RECORDS[cfg.entity]}
    s, t = session_with((200, {}, {"done": True, "records": [record]}))
    [raw] = source(cfg, None, session=s)
    soql = qs(t.requests[0])["q"][0]
    assert f" FROM {sobject} WHERE IsDeleted = false ORDER BY SystemModstamp ASC" in soql
    assert urlpath(t.requests[0]).endswith("/queryAll")
    selected = set(soql.removeprefix("SELECT ").split(" FROM ")[0].split(", "))
    assert not selected & {"Amount", "OwnerId", "Description", "UnitPrice", "TotalPrice"}
    assert ("Name" in selected) == (cfg.entity == "product")
    row = to_row(raw, cfg)
    assert REJECT_COLUMN not in row
    assert set(row) == set(cfg.allow)
    assert row["source_updated_at"] == "2026-12-01T10:00:00+00:00"
    assert len(row["source_key"]) == 18
    assert all(len(row[k]) == 18 for k in cfg.sf_id_fields)
    assert "secret" not in str(row) and "Jane" not in str(row)


def urlpath(request: Any) -> str:
    return request.url.split("?")[0]


@pytest.mark.parametrize(
    "cfg, field, value",
    [
        (SALESFORCE_OPPORTUNITY, "is_won", "Jane Doe"),
        (SALESFORCE_OPPORTUNITY, "close_date", "call Jane"),
        (SALESFORCE_OPPORTUNITY, "close_date", "2027-01-31T00:00:00Z"),
        (SALESFORCE_OPPORTUNITY_LINE, "quantity", "two"),
        (SALESFORCE_OPPORTUNITY_LINE, "quantity", True),
        (SALESFORCE_PRODUCT, "is_active", 1),
    ],
)
def test_wrong_typed_value_rejects_its_row_only(cfg: FeedConfig, field: str, value: Any) -> None:
    row = to_row({"source_key": ID18, field: value}, cfg)
    assert row["source_key"] == ID18 and row[REJECT_COLUMN]
    assert field not in row


@pytest.mark.parametrize("cfg", NEW_FEEDS, ids=lambda c: c.entity)
def test_a_missing_field_does_not_reject(cfg: FeedConfig) -> None:
    key = ID18 if cfg.source == "salesforce" else "a1"
    assert to_row({"source_key": key}, cfg) == {"source_key": key}


@pytest.mark.parametrize("source, cfg, table", SN_FEEDS, ids=lambda v: getattr(v, "entity", ""))
def test_servicenow_table_fields_and_delta(
    sn_env, source: Any, cfg: FeedConfig, table: str
) -> None:
    s, t = session_with(*one_row_pages(SN_RECORD))
    [raw] = source(cfg, datetime(2026, 11, 30, tzinfo=UTC), session=s)
    assert urlpath(t.requests[0]).endswith(f"/api/now/table/{table}")
    params = qs(t.requests[0])
    assert params["sysparm_query"][0] == (
        "sys_updated_on>=2026-11-30 00:00:00^ORDERBYsys_updated_on^ORDERBYsys_id"
    )
    selected = set(params["sysparm_fields"][0].split(","))
    assert not selected & {"short_description", "description", "node", "resource", "assigned_to"}
    assert not selected & {"caller_id", "contact", "comments", "work_notes", "message_key"}
    row = to_row(raw, cfg)
    assert REJECT_COLUMN not in row and set(row) == set(cfg.allow)
    assert row["source_updated_at"] == "2026-12-01T10:00:00+00:00"
    assert row["closed_at"] is None
    assert "secret" not in str(row) and "host-1" not in str(row)


def test_security_incident_and_mss_case_share_the_ticket_fields() -> None:
    assert SERVICENOW_SECURITY_INCIDENT.allow == SERVICENOW_TICKET.allow
    assert SERVICENOW_MSS_CASE.allow == SERVICENOW_TICKET.allow


def test_alert_fields(sn_env) -> None:
    s, t = session_with(*one_row_pages(SN_RECORD))
    [raw] = servicenow_alerts(SERVICENOW_ALERT, None, session=s)
    assert set(qs(t.requests[0])["sysparm_fields"][0].split(",")) == {
        "sys_id",
        "number",
        "state",
        "severity",
        "source",
        "incident",
        "cmdb_ci",
        "initial_remote_time",
        "closed_at",
        "sys_updated_on",
    }
    assert raw["source_incident_key"] == "inc1" and raw["source_ci_key"] == "ci1"
    assert raw["source_tool"] == "Monitor"
    assert raw["first_event_at"] == SN_STAMP


def test_a_field_the_instance_lacks_arrives_empty(sn_env) -> None:
    record = {"sys_id": "a1", "sys_updated_on": SN_STAMP}
    s, _ = session_with(*one_row_pages(record))
    [raw] = servicenow_alerts(SERVICENOW_ALERT, None, session=s)
    row = to_row(raw, SERVICENOW_ALERT)
    assert REJECT_COLUMN not in row and row["first_event_at"] is None


def test_field_override_per_new_feed(sn_env, monkeypatch) -> None:
    monkeypatch.setenv("SOURCES__SERVICENOW__MSS_CASE_FIELD_SOURCE_COMPANY_KEY", "account")
    s, t = session_with(*one_row_pages({**SN_RECORD, "account": "acc1"}))
    [raw] = servicenow_mss_cases(SERVICENOW_MSS_CASE, None, session=s)
    assert raw["source_company_key"] == "acc1"
    assert "account" in qs(t.requests[0])["sysparm_fields"][0].split(",")


def test_ticket_table_setting_does_not_move_the_other_feeds(sn_env, monkeypatch) -> None:
    monkeypatch.setenv("SOURCES__SERVICENOW__TABLE", "u_tickets")
    for source, cfg, table in SN_FEEDS:
        s, t = session_with(*one_row_pages(SN_RECORD))
        list(source(cfg, None, session=s))
        assert urlpath(t.requests[0]).endswith(f"/{table}")


def test_mss_case_table_and_query_filter_every_request(sn_env, monkeypatch) -> None:
    monkeypatch.setenv("SOURCES__SERVICENOW__MSS_CASE_TABLE", "u_mss_case")
    flt = "u_service=mss^ORu_serviceINa,b^company.nameISNOTEMPTY"
    monkeypatch.setenv("SOURCES__SERVICENOW__MSS_CASE_QUERY", flt)
    s, t = session_with(*one_row_pages(SN_RECORD))
    list(servicenow_mss_cases(SERVICENOW_MSS_CASE, None, session=s))
    assert urlpath(t.requests[0]).endswith("/api/now/table/u_mss_case")
    queries = [qs(r)["sysparm_query"][0] for r in t.requests]
    assert queries[0] == f"{flt}^ORDERBYsys_updated_on^ORDERBYsys_id"
    assert queries[1] == f"{flt}^sys_updated_on={SN_STAMP}^sys_id>a1^ORDERBYsys_id"
    assert all(q.startswith(flt + "^") for q in queries)
    # the filter applies to no other feed
    s, t = session_with(*one_row_pages(SN_RECORD))
    list(servicenow_alerts(SERVICENOW_ALERT, None, session=s))
    assert "u_service" not in qs(t.requests[0])["sysparm_query"][0]


@pytest.mark.parametrize(
    "value", ["sys_user/../x", "incident?sysparm_fields=description", "a b", "U_CASE", "a.b"]
)
def test_bad_mss_case_table_is_refused_before_any_request(sn_env, monkeypatch, value) -> None:
    monkeypatch.setenv("SOURCES__SERVICENOW__MSS_CASE_TABLE", value)
    with pytest.raises(http.SourceConfigError, match="mss_case_table"):
        servicenow_mss_cases(SERVICENOW_MSS_CASE, None)


@pytest.mark.parametrize(
    "value",
    [
        "a=1^NQb=2",
        "a=1^ORDERBYnumber",
        "a=1^GROUPBYcompany",
        "a=1^EQ",
        "^a=1",
        "a=1^",
        "ORa=1",
        "a=1^^b=2",
        "sys_created_on>javascript:gs.daysAgo(1)",
        "a=1\n",
        "a=1^123TEXTQUERY321=x",
        "justtext",
        "a=" + "x" * 2000,
    ],
)
def test_bad_mss_case_query_is_refused_before_any_request(sn_env, monkeypatch, value) -> None:
    monkeypatch.setenv("SOURCES__SERVICENOW__MSS_CASE_QUERY", value)
    with pytest.raises(http.SourceConfigError, match="mss_case_query") as e:
        servicenow_mss_cases(SERVICENOW_MSS_CASE, None)
    assert value not in str(e.value)


def test_salesforce_boolean_and_number_survive_a_destination_that_returns_ints() -> None:
    load_sources()
    loader = get_loader("salesforce", "opportunity_line")()
    record = loader._item({"source_key": ID18, "quantity": 2, "row_seq": 1})  # type: ignore[attr-defined]
    assert record.payload["quantity"] == 2.0 and isinstance(record.payload["quantity"], float)
    product = get_loader("salesforce", "product")()
    record = product._item({"source_key": ID18, "is_active": 0, "row_seq": 1})  # type: ignore[attr-defined]
    assert record.payload["is_active"] is False
    assert timedelta(0) < loader.overlap  # type: ignore[attr-defined]


# ---- <entity>_initial_since: bounds a ServiceNow feed's first run --------------------------------

INITIAL_FEEDS = [(servicenow_tickets, SERVICENOW_TICKET), *((s, c) for s, c, _ in SN_FEEDS)]
EMPTY = (200, {}, {"result": []})


def first_query(source: Any, cfg: FeedConfig, since: datetime | None) -> str:
    s, t = session_with(EMPTY)
    list(source(cfg, since, session=s))
    return qs(t.requests[0])["sysparm_query"][0]


@pytest.mark.parametrize("source, cfg", INITIAL_FEEDS, ids=lambda v: getattr(v, "entity", ""))
@pytest.mark.parametrize(
    "value, bound",
    [
        ("2026-01-02", "2026-01-02 00:00:00"),
        ("2026-01-02T03:04:05Z", "2026-01-02 03:04:05"),
        ("2026-01-02 03:04:05+00:00", "2026-01-02 03:04:05"),
    ],
)
def test_initial_since_bounds_only_a_run_without_a_watermark(
    sn_env, monkeypatch, source: Any, cfg: FeedConfig, value: str, bound: str
) -> None:
    monkeypatch.setenv(f"SOURCES__SERVICENOW__{cfg.entity.upper()}_INITIAL_SINCE", value)
    assert first_query(source, cfg, None).startswith(f"sys_updated_on>={bound}^ORDERBY")
    # a watermark wins, earlier or later than the setting
    for year in (2025, 2026):
        query = first_query(source, cfg, datetime(year, 11, 30, tzinfo=UTC))
        assert query.startswith(f"sys_updated_on>={year}-11-30 00:00:00^ORDERBY")


def test_initial_since_is_per_feed(sn_env, monkeypatch) -> None:
    monkeypatch.setenv("SOURCES__SERVICENOW__ALERT_INITIAL_SINCE", "2026-01-02")
    query = first_query(servicenow_security_incidents, SERVICENOW_SECURITY_INCIDENT, None)
    assert query.startswith("ORDERBY")


@pytest.mark.parametrize(
    "value",
    [
        "yesterday",
        "20260102",
        "2026-1-2",
        "2026-02-30",
        "2026-01-02T03:04:05",
        "2026-01-02T03:04:05+01:00",
        "2026-01-02T03:04Z",
        "2026-01-02^ORDERBYnumber",
        "2999-01-01",
        "2999-01-01T00:00:00Z",
    ],
)
def test_bad_initial_since_is_refused_before_any_request(sn_env, monkeypatch, value) -> None:
    monkeypatch.setenv("SOURCES__SERVICENOW__ALERT_INITIAL_SINCE", value)
    for since in (None, datetime(2026, 1, 1, tzinfo=UTC)):
        with pytest.raises(http.SourceConfigError, match="alert_initial_since") as e:
            servicenow_alerts(SERVICENOW_ALERT, since)
        assert value not in str(e.value)


async def test_initial_since_applies_until_a_row_sets_the_watermark(sn_env, monkeypatch) -> None:
    monkeypatch.setenv("SOURCES__SERVICENOW__ALERT_INITIAL_SINCE", "2026-01-02")
    queries: list[str] = []

    class SourceStaging(FakeStaging):
        responses: tuple[Any, ...] = ()

        def extract(self, cfg: FeedConfig, since: datetime | None) -> Any:
            s, t = session_with(*self.responses)
            self.rows = [to_row(r, cfg) for r in servicenow_alerts(cfg, since, session=s)]
            queries.append(qs(t.requests[0])["sysparm_query"][0].split("^")[0])
            return super().extract(cfg, since)

    staging = SourceStaging()
    load_sources()
    ld = staged_loader(staging, type(get_loader("servicenow", "alert")()))
    staging.responses = (EMPTY,)
    empty = await ld.fetch_page(ctx())
    assert empty.watermark is None and empty.records == []
    staging.responses = one_row_pages(SN_RECORD)
    page = await ld.fetch_page(ctx(empty.watermark))
    assert page.watermark == "2026-12-01T10:00:00+00:00"
    staging.responses = (EMPTY,)
    await ld.fetch_page(ctx(page.watermark))
    assert queries == [
        "sys_updated_on>=2026-01-02 00:00:00",
        "sys_updated_on>=2026-01-02 00:00:00",
        "sys_updated_on>=2026-12-01 09:55:00",
    ]


def test_seen_sys_ids_are_stored_compactly_without_losing_identity() -> None:
    hex_id = "0123456789abcdef" * 2
    assert servicenow._seen_key(hex_id) == bytes.fromhex(hex_id)
    # anything else stays as it is: upper case must not collapse onto the lower-case id
    for sid in (hex_id.upper(), "a1", hex_id[:-2], hex_id + "00", "g" * 32):
        assert servicenow._seen_key(sid) == sid
