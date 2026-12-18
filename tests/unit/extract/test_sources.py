"""Salesforce / ServiceNow sources with HTTP mocked through a fake requests transport."""

import json
import os
import re
from dataclasses import replace
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlparse

import pytest
import requests
from requests.adapters import BaseAdapter

from cem.ingestion.extract import SALESFORCE_ACCOUNT, SERVICENOW_TICKET, http
from cem.ingestion.extract.salesforce import salesforce_accounts
from cem.ingestion.extract.servicenow import servicenow_tickets
from cem.ingestion.extract.transform import strip

SF_BASE = "https://acme.example.invalid"
SN_BASE = "https://acme.service-now.example.invalid"
FAKE_TOKEN = "fake-token-for-tests"
ID15 = "001000000000001"  # 15-char Id; its 18-char form is ID15 + 'AAA'
ID18 = ID15 + "AAA"


class FakeTransport(BaseAdapter):
    """Serves queued (status, headers, json) responses in order and records every request."""

    def __init__(self, *responses):
        super().__init__()
        self.queue = list(responses)
        self.requests = []

    def send(self, request, **kwargs):
        self.requests.append(request)
        status, headers, body = self.queue.pop(0)
        r = requests.Response()
        r.status_code = status
        r.headers.update(headers)
        r._content = json.dumps(body).encode()
        r.url = request.url
        r.request = request
        return r

    def close(self):
        pass


def session_with(*responses):
    s = requests.Session()
    t = FakeTransport(*responses)
    s.mount("https://", t)
    return s, t


def qs(request):
    return parse_qs(urlparse(request.url).query)


@pytest.fixture(autouse=True)
def env_only_dlt_lookup(monkeypatch):
    """Settings come from the environment only: a developer's local .dlt/*.toml must not leak in."""
    monkeypatch.setattr(
        http, "_lookup", lambda kind, key: os.environ.get(key.replace(".", "__").upper())
    )


@pytest.fixture
def sf_env(monkeypatch):
    monkeypatch.setenv("SOURCES__SALESFORCE__BASE_URL", SF_BASE)
    monkeypatch.setenv("SOURCES__SALESFORCE__ACCESS_TOKEN", FAKE_TOKEN)


@pytest.fixture
def sn_env(monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__BASE_URL", SN_BASE)
    monkeypatch.setenv("SOURCES__SERVICENOW__USERNAME", "fake-user")
    monkeypatch.setenv("SOURCES__SERVICENOW__PASSWORD", "fake-pass")


def sf_record(id_, name="Acme", parent=None, deleted=False, stamp="2026-12-01T10:00:00.000+0000"):
    return {
        "attributes": {"type": "Account", "url": f"/services/data/v62.0/sobjects/Account/{id_}"},
        "Id": id_,
        "Name": name,
        "ParentId": parent,
        "SystemModstamp": stamp,
        "IsDeleted": deleted,
        "Description": "customer secret text",
    }


# --- feeds -------------------------------------------------------------------------------------


def test_feed_configs_are_complete_and_hold_no_content_fields():
    banned = re.compile(
        r"descr|comment|note|email|mail|phone|caller|assign|contact|name_of|user|address", re.I
    )
    for cfg in (SALESFORCE_ACCOUNT, SERVICENOW_TICKET):
        assert set(cfg.column_types) == set(cfg.allow)
        assert {cfg.key_field, cfg.updated_at_field} <= set(cfg.allow)
        assert set(cfg.sf_id_fields) | set(cfg.local_time_fields) <= set(cfg.allow)
        for f in cfg.allow:
            assert f == "source_name" or not banned.search(f), (cfg.source, f)
            if f.endswith("_at"):
                assert cfg.column_types[f] == "timestamp", f


# --- salesforce --------------------------------------------------------------------------------


def test_salesforce_pages_ids_and_no_description(sf_env):
    cfg = SALESFORCE_ACCOUNT
    page1 = (
        200,
        {},
        {
            "done": False,
            "nextRecordsUrl": "/services/data/v62.0/query/01gXX-2000",
            "records": [sf_record(ID15, parent=ID18), sf_record("001000000000002AAA")],
        },
    )
    page2 = (200, {}, {"done": True, "records": [sf_record("001000000000003AAA", name="Third")]})
    s, t = session_with(page1, page2)
    raw = list(salesforce_accounts(cfg, None, session=s))
    assert len(raw) == 3
    assert len(t.requests) == 2
    assert t.requests[1].url == SF_BASE + "/services/data/v62.0/query/01gXX-2000"
    assert t.requests[0].headers["Authorization"] == f"Bearer {FAKE_TOKEN}"
    assert all(
        set(r) <= set(cfg.allow) for r in raw
    )  # CEM names only; no Description, no attributes
    out = [strip(r, cfg) for r in raw]
    assert out[0]["source_key"] == ID18 and len(out[0]["source_key"]) == 18
    assert out[0]["source_parent_key"] == ID18
    assert out[0]["source_updated_at"] == "2026-12-01T10:00:00+00:00"
    assert all("Description" not in o and "description" not in o for o in out)
    assert out[2]["source_name"] == "Third"


def test_salesforce_15_and_18_char_ids_give_one_key(sf_env):
    cfg = SALESFORCE_ACCOUNT
    s, _ = session_with((200, {}, {"done": True, "records": [sf_record(ID15), sf_record(ID18)]}))
    keys = {strip(r, cfg)["source_key"] for r in salesforce_accounts(cfg, None, session=s)}
    assert keys == {ID18}


def test_salesforce_soql_excludes_deleted_and_uses_queryall(sf_env):
    cfg = SALESFORCE_ACCOUNT
    s, t = session_with((200, {}, {"done": True, "records": [sf_record(ID15)]}))
    raw = list(salesforce_accounts(cfg, None, session=s))
    assert all("is_deleted" not in r and "IsDeleted" not in r for r in raw)
    req = t.requests[0]
    assert urlparse(req.url).path == "/services/data/v62.0/queryAll"
    soql = qs(req)["q"][0]
    select = soql.split(" FROM ")[0]
    assert "IsDeleted" not in select
    assert "WHERE IsDeleted = false" in soql
    assert soql.endswith("ORDER BY SystemModstamp ASC")


def test_salesforce_since_is_inclusive(sf_env):
    cfg = SALESFORCE_ACCOUNT
    s, t = session_with((200, {}, {"done": True, "records": []}))
    list(salesforce_accounts(cfg, datetime(2026, 12, 1, 10, 0, 0, 123000, UTC), session=s))
    soql = qs(t.requests[0])["q"][0]
    assert "IsDeleted = false AND SystemModstamp >= 2026-12-01T10:00:00Z" in soql
    assert "SystemModstamp >" not in soql.replace("SystemModstamp >=", "")


def test_salesforce_repeated_next_link_raises(sf_env):
    cfg = SALESFORCE_ACCOUNT
    page = (
        200,
        {},
        {
            "done": False,
            "nextRecordsUrl": "/services/data/v62.0/query/01g-1",
            "records": [sf_record(ID15)],
        },
    )
    s, _ = session_with(page, page, page)
    with pytest.raises(http.PagingLoop):
        list(salesforce_accounts(cfg, None, session=s))


def test_salesforce_page_cap(sf_env, monkeypatch):
    cfg = SALESFORCE_ACCOUNT
    monkeypatch.setenv("SOURCES__SALESFORCE__MAX_PAGES", "2")
    pages = [
        (
            200,
            {},
            {
                "done": False,
                "nextRecordsUrl": f"/services/data/v62.0/query/01g-{i}",
                "records": [sf_record(ID15)],
            },
        )
        for i in range(5)
    ]
    s, _ = session_with(*pages)
    with pytest.raises(http.PagingLoop):
        list(salesforce_accounts(cfg, None, session=s))


@pytest.mark.parametrize(
    "ref",
    ["http://acme.example.invalid/x", "//acme.example.invalid/x", "https://evil.example.invalid/x"],
)
def test_check_host_requires_https_same_host(ref):
    with pytest.raises(http.UnexpectedNextUrl):
        http.check_host(ref, "acme.example.invalid")
    http.check_host("/relative/x", "acme.example.invalid")
    http.check_host("https://ACME.example.invalid/x", "acme.example.invalid")


@pytest.mark.parametrize("version", ["62.0", "v62", "v62.0/../x", "v62.0 "])
def test_salesforce_api_version_validated(sf_env, monkeypatch, version):
    monkeypatch.setenv("SOURCES__SALESFORCE__API_VERSION", version)
    with pytest.raises(http.SourceConfigError, match="api_version"):
        salesforce_accounts(SALESFORCE_ACCOUNT, None)


def test_base_url_rejects_userinfo(monkeypatch):
    monkeypatch.setenv(
        "SOURCES__SALESFORCE__BASE_URL", "https://user:pw-value@acme.example.invalid"
    )
    monkeypatch.setenv("SOURCES__SALESFORCE__ACCESS_TOKEN", FAKE_TOKEN)
    with pytest.raises(http.SourceConfigError) as e:
        salesforce_accounts(SALESFORCE_ACCOUNT, None)
    assert "pw-value" not in str(e.value)


def test_salesforce_refuses_next_link_to_another_host(sf_env):
    cfg = SALESFORCE_ACCOUNT
    s, _ = session_with(
        (
            200,
            {},
            {
                "done": False,
                "nextRecordsUrl": "https://evil.example.invalid/x",
                "records": [sf_record(ID15)],
            },
        )
    )
    with pytest.raises(http.UnexpectedNextUrl):
        list(salesforce_accounts(cfg, None, session=s))


def test_salesforce_missing_credentials_named_not_echoed(monkeypatch):
    cfg = SALESFORCE_ACCOUNT
    monkeypatch.setenv("SOURCES__SALESFORCE__BASE_URL", SF_BASE)
    monkeypatch.delenv("SOURCES__SALESFORCE__ACCESS_TOKEN", raising=False)
    monkeypatch.setenv("SOURCES__SALESFORCE__CLIENT_ID", "fake-client-id-value")
    with pytest.raises(http.MissingCredentials) as e:
        salesforce_accounts(cfg, None)
    assert "client_secret" in str(e.value) and "fake-client-id-value" not in str(e.value)
    monkeypatch.delenv("SOURCES__SALESFORCE__BASE_URL")
    with pytest.raises(http.MissingCredentials, match="base_url"):
        salesforce_accounts(cfg, None)


def test_salesforce_rejects_non_https_base_url(monkeypatch):
    monkeypatch.setenv("SOURCES__SALESFORCE__BASE_URL", "http://plain.example.invalid")
    monkeypatch.setenv("SOURCES__SALESFORCE__ACCESS_TOKEN", FAKE_TOKEN)
    with pytest.raises(http.SourceConfigError, match="https"):
        salesforce_accounts(SALESFORCE_ACCOUNT, None)


# --- servicenow --------------------------------------------------------------------------------


def sn_record(sys_id, **kw):
    r = {
        "sys_id": sys_id,
        "number": "INC0010001",
        "sys_class_name": "incident",
        "state": "2",
        "severity": "3",
        "priority": "4",
        "company": "c0ffee",
        "opened_at": "2026-12-01 08:30:00",
        "resolved_at": "",
        "closed_at": "",
        "sys_updated_on": "2026-12-01 09:00:00",
        "short_description": "printer on fire",
        "caller_id": "someone",
    }
    r.update(kw)
    return r


def sn_page(*recs):
    return (200, {}, {"result": list(recs)})


def test_servicenow_fields_and_cleaning(sn_env):
    cfg = SERVICENOW_TICKET
    s, t = session_with(sn_page(sn_record("a1", closed_at="2026-12-02 10:00:00")))
    raw = list(servicenow_tickets(cfg, None, session=s))
    assert len(t.requests) == 1
    first = qs(t.requests[0])
    assert set(first["sysparm_fields"][0].split(",")) == {
        "sys_id",
        "number",
        "sys_class_name",
        "state",
        "severity",
        "priority",
        "company",
        "opened_at",
        "resolved_at",
        "closed_at",
        "sys_updated_on",
    }
    assert first["sysparm_exclude_reference_link"] == ["true"]
    assert first["sysparm_display_value"] == ["false"]
    assert first["sysparm_offset"] == ["0"] and "sysparm_limit" in first
    assert "short_description" not in t.requests[0].url and "caller" not in t.requests[0].url
    assert t.requests[0].headers["Authorization"].startswith("Basic ")
    assert all(set(r) <= set(cfg.allow) for r in raw)
    out = [strip(r, cfg) for r in raw]
    assert out[0]["source_key"] == "a1" and out[0]["source_company_key"] == "c0ffee"
    assert out[0]["opened_at"] == "2026-12-01T08:30:00+00:00"
    assert out[0]["resolved_at"] is None and out[0]["closed_at"] == "2026-12-02T10:00:00+00:00"
    assert out[0]["source_updated_at"] == "2026-12-01T09:00:00+00:00"
    assert "short_description" not in out[0]


class FakeServiceNow(BaseAdapter):
    """A tiny Table API: evaluates the request's own sysparm_query over a fixed row list.

    Supports exactly what the client emits: terms joined by ^ of `field>=v`, `field>v`, `field=v`, and
    ORDERBY<field>; plus sysparm_limit / sysparm_offset / sysparm_fields. Anything else (^OR, ^NQ, ...)
    fails the test, so the client cannot lean on behaviour the real API would not provide.
    """

    TERM = re.compile(r"(\w+)(>=|>|=)(.*)")

    def __init__(self, rows, after_request=None, row_cap=None):
        super().__init__()
        self.rows, self.requests, self.after_request = rows, [], after_request
        self.row_cap = row_cap  # the instance's own per-request row limit

    def send(self, request, **kwargs):
        self.requests.append(request)
        q = qs(request)
        filters, order = [], []
        for term in q["sysparm_query"][0].split("^"):
            if term.startswith("ORDERBY"):
                order.append(term[len("ORDERBY") :])
                continue
            m = self.TERM.fullmatch(term)
            assert m, f"unsupported query term {term!r}"
            filters.append(m.groups())
        ops = {">=": lambda a, b: a >= b, ">": lambda a, b: a > b, "=": lambda a, b: a == b}
        hit = [r for r in self.rows if all(ops[op](r[f], v) for f, op, v in filters)]
        hit.sort(key=lambda r: tuple(r[f] for f in order))
        off, lim = int(q["sysparm_offset"][0]), int(q["sysparm_limit"][0])
        fields = q["sysparm_fields"][0].split(",")
        lim = lim if self.row_cap is None else min(lim, self.row_cap)
        body = {"result": [{f: r.get(f, "") for f in fields} for r in hit[off : off + lim]]}
        if self.after_request:
            self.after_request(len(self.requests))
        resp = requests.Response()
        resp.status_code, resp._content, resp.url, resp.request = (
            200,
            json.dumps(body).encode(),
            request.url,
            request,
        )
        resp.headers["X-Total-Count"] = str(len(hit))
        return resp

    def close(self):
        pass


def fake_sn(rows, after_request=None, row_cap=None):
    s = requests.Session()
    t = FakeServiceNow(rows, after_request, row_cap)
    s.mount("https://", t)
    return s, t


def sn_rows(spec):
    """spec: iterable of (sys_updated_on, sys_id) -> ServiceNow-shaped rows."""
    return [sn_record(sid, sys_updated_on=ts) for ts, sid in spec]


def stamp(minute):
    return f"2026-12-01 09:{minute:02d}:00"


def expected(spec, since=None):
    return sorted((ts, sid) for ts, sid in spec if since is None or ts >= since)


def pulled(cfg, session, since=None):
    return [
        (r["source_updated_at"], r["source_key"])
        for r in servicenow_tickets(cfg, since, session=session)
    ]


GROUP_CASES = {
    "group_equals_page_size": [(stamp(1), f"g{i:02d}") for i in range(10)] + [(stamp(2), "z1")],
    "group_larger_than_page_size": [(stamp(1), f"g{i:02d}") for i in range(25)]
    + [(stamp(2), "z1")],
    "group_straddles_boundary": (
        [(stamp(0), f"a{i}") for i in range(6)]
        + [(stamp(1), f"b{i}") for i in range(7)]
        + [(stamp(2), "z1")]
    ),
    "unique_timestamps": [(stamp(i), f"u{i:02d}") for i in range(23)],
    "all_rows_one_group_exact_multiple": [(stamp(1), f"g{i:02d}") for i in range(20)],
    "single_row": [(stamp(5), "only")],
}


@pytest.mark.parametrize("name", sorted(GROUP_CASES))
def test_servicenow_every_row_exactly_once(sn_env, monkeypatch, name):
    cfg = SERVICENOW_TICKET
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    spec = GROUP_CASES[name]
    s, t = fake_sn(sn_rows(spec))
    got = pulled(cfg, s)  # raw rows carry the server timestamp: compare as (ts, sys_id)
    assert got == expected(spec)
    assert len(set(got)) == len(got)
    assert all(qs(r)["sysparm_offset"] == ["0"] for r in t.requests)
    assert all("OR" not in qs(r)["sysparm_query"][0].replace("ORDERBY", "") for r in t.requests)


@pytest.mark.parametrize("cap", [3, 0])
def test_servicenow_instance_row_cap_below_page_size_fails_loudly(sn_env, monkeypatch, cap):
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    s, t = fake_sn(sn_rows(GROUP_CASES["unique_timestamps"]), row_cap=cap)
    with pytest.raises(http.SourceDataError, match="page_size") as e:
        pulled(SERVICENOW_TICKET, s)
    assert "u0" not in str(e.value) and len(t.requests) == 1


def test_servicenow_row_cap_inside_a_tie_group_fails_loudly(sn_env, monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    rows = sn_rows(GROUP_CASES["group_larger_than_page_size"])
    s, t = fake_sn(rows, row_cap=10)

    def lower_cap(n):  # the group page comes back short although more rows match
        t.row_cap = 4

    t.after_request = lower_cap
    with pytest.raises(http.SourceDataError, match="page_size"):
        pulled(SERVICENOW_TICKET, s)
    assert len(t.requests) == 2


@pytest.mark.parametrize("header", [{}, {"X-Total-Count": "junk"}, {"X-Total-Count": "1"}])
def test_servicenow_short_page_without_a_higher_total_is_the_end(sn_env, header):
    s, t = session_with((200, header, {"result": [sn_record("a1")]}))
    assert len(pulled(SERVICENOW_TICKET, s)) == 1 and len(t.requests) == 1


def test_servicenow_empty_result(sn_env):
    s, t = fake_sn([])
    assert pulled(SERVICENOW_TICKET, s) == [] and len(t.requests) == 1


def test_servicenow_since_first_page_and_exactly_once(sn_env, monkeypatch):
    cfg = SERVICENOW_TICKET
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    spec = [(stamp(0), f"old{i}") for i in range(4)] + [(stamp(3), f"n{i:02d}") for i in range(15)]
    s, t = fake_sn(sn_rows(spec))
    got = pulled(cfg, s, datetime(2026, 12, 1, 9, 3, tzinfo=UTC))
    assert got == expected(spec, since=stamp(3)) and len(got) == 15
    assert qs(t.requests[0])["sysparm_query"][0].startswith(f"sys_updated_on>={stamp(3)}^")


def test_servicenow_group_paged_through_with_and_only_queries(sn_env, monkeypatch):
    cfg = SERVICENOW_TICKET
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    s, t = fake_sn(sn_rows(GROUP_CASES["group_larger_than_page_size"]))
    pulled(cfg, s)
    q = [qs(r)["sysparm_query"][0] for r in t.requests]
    assert q[0] == "ORDERBYsys_updated_on^ORDERBYsys_id"
    assert q[1] == f"sys_updated_on={stamp(1)}^sys_id>g09^ORDERBYsys_id"
    assert q[2] == f"sys_updated_on={stamp(1)}^sys_id>g19^ORDERBYsys_id"
    assert q[3] == f"sys_updated_on>{stamp(1)}^ORDERBYsys_updated_on^ORDERBYsys_id"
    assert len(q) == 4


def test_old_inclusive_only_loop_fails_the_oversized_group(sn_env, monkeypatch):
    """Mutation check: the previous `>=`-only loop cannot get through a tie group of page_size or more."""
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    spec = GROUP_CASES["group_larger_than_page_size"]
    s, _ = fake_sn(sn_rows(spec))

    def old_loop():
        lower, last, seen = None, None, []
        for _ in range(50):
            q = (
                "ORDERBYsys_updated_on^ORDERBYsys_id"
                if lower is None
                else f"sys_updated_on>={lower}^ORDERBYsys_updated_on^ORDERBYsys_id"
            )
            resp = s.get(
                SN_BASE + "/api/now/table/incident",
                params={
                    "sysparm_query": q,
                    "sysparm_fields": "sys_id,sys_updated_on",
                    "sysparm_limit": 10,
                    "sysparm_offset": 0,
                },
            ).json()["result"]
            fresh = [r for r in resp if last is None or (r["sys_updated_on"], r["sys_id"]) > last]
            if len(resp) >= 10 and not fresh:
                raise RuntimeError("no progress")
            for r in fresh:
                last = (r["sys_updated_on"], r["sys_id"])
                seen.append(last)
            if len(resp) < 10:
                return seen
            lower = last[0]
        raise RuntimeError("no end")

    with pytest.raises(RuntimeError):
        old_loop()
    s2, _ = fake_sn(sn_rows(spec))
    assert pulled(SERVICENOW_TICKET, s2) == expected(spec)


def test_servicenow_mid_run_update_is_not_skipped(sn_env, monkeypatch):
    cfg = SERVICENOW_TICKET
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "2")
    spec = [(stamp(0), "a1"), (stamp(1), "a2"), (stamp(2), "a3")]
    rows = sn_rows(spec)

    def bump(n):  # a1 is updated after the first page was served
        if n == 1:
            rows[0]["sys_updated_on"] = stamp(3)

    s, _ = fake_sn(rows, bump)
    got = pulled(cfg, s)
    assert {k for _, k in got} == {"a1", "a2", "a3"}  # nothing skipped
    assert got == [(stamp(0), "a1"), (stamp(1), "a2"), (stamp(2), "a3"), (stamp(3), "a1")]


def test_servicenow_non_advancing_server_raises(sn_env, monkeypatch):
    cfg = SERVICENOW_TICKET
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "2")
    same = sn_page(sn_record("a1"), sn_record("a2"))
    s, _ = session_with(same, same)
    with pytest.raises(http.PagingLoop):
        list(servicenow_tickets(cfg, None, session=s))


def test_servicenow_page_cap_counts_group_pages(sn_env, monkeypatch):
    cfg = SERVICENOW_TICKET
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    monkeypatch.setenv("SOURCES__SERVICENOW__MAX_PAGES", "2")
    s, _ = fake_sn(sn_rows(GROUP_CASES["group_larger_than_page_size"]))
    with pytest.raises(http.PagingLoop):
        list(servicenow_tickets(cfg, None, session=s))


def test_servicenow_row_without_keyset_raises(sn_env):
    s, _ = session_with(sn_page(sn_record("a1", sys_updated_on="")))
    with pytest.raises(http.SourceDataError):
        list(servicenow_tickets(SERVICENOW_TICKET, None, session=s))


def test_servicenow_sysparm_fields_follow_allow_list(sn_env):
    cfg = SERVICENOW_TICKET
    narrow = replace(cfg, allow=("source_key", "source_updated_at"))
    s, t = session_with(sn_page())
    list(servicenow_tickets(narrow, None, session=s))
    assert qs(t.requests[0])["sysparm_fields"] == ["sys_id,sys_updated_on"]


def test_servicenow_since_query(sn_env):
    cfg = SERVICENOW_TICKET
    s, t = session_with(sn_page())
    list(servicenow_tickets(cfg, datetime(2026, 12, 1, 9, 0), session=s))  # naive is UTC
    assert qs(t.requests[0])["sysparm_query"] == [
        "sys_updated_on>=2026-12-01 09:00:00^ORDERBYsys_updated_on^ORDERBYsys_id"
    ]


@pytest.mark.parametrize("table", ["Incident", "incident^x", "a b", "../x"])
def test_servicenow_table_validated(sn_env, monkeypatch, table):
    monkeypatch.setenv("SOURCES__SERVICENOW__TABLE", table)
    with pytest.raises(http.SourceConfigError, match="table"):
        servicenow_tickets(SERVICENOW_TICKET, None)


@pytest.mark.parametrize("size", ["0", "10001", "-1", "abc"])
def test_servicenow_page_size_range(sn_env, monkeypatch, size):
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", size)
    with pytest.raises(http.SourceConfigError, match="page_size"):
        servicenow_tickets(SERVICENOW_TICKET, None)


def test_servicenow_reference_object_value_unwrapped(sn_env):
    cfg = SERVICENOW_TICKET
    s, _ = session_with(sn_page(sn_record("a1", company={"link": "https://x", "value": "c1"})))
    out = [strip(r, cfg) for r in servicenow_tickets(cfg, None, session=s)]
    assert out[0]["source_company_key"] == "c1"


def test_servicenow_missing_credentials_named_not_echoed(monkeypatch):
    cfg = SERVICENOW_TICKET
    monkeypatch.setenv("SOURCES__SERVICENOW__BASE_URL", SN_BASE)
    monkeypatch.delenv("SOURCES__SERVICENOW__ACCESS_TOKEN", raising=False)
    monkeypatch.setenv("SOURCES__SERVICENOW__USERNAME", "fake-user-value")
    monkeypatch.delenv("SOURCES__SERVICENOW__PASSWORD", raising=False)
    with pytest.raises(http.MissingCredentials) as e:
        servicenow_tickets(cfg, None)
    assert "password" in str(e.value) and "fake-user-value" not in str(e.value)


def test_servicenow_http_error_does_not_echo_credentials(sn_env):
    cfg = SERVICENOW_TICKET
    s, _ = session_with((401, {}, {"error": {"message": "User Not Authenticated"}}))
    with pytest.raises(Exception) as e:
        list(servicenow_tickets(cfg, None, session=s))
    assert "fake-pass" not in str(e.value) and "fake-user" not in str(e.value)


def test_configuration_errors_are_not_retried_and_are_safe_to_store():
    for cls in (http.SourceConfigError, http.MissingCredentials):
        assert cls.retryable is False and cls.safe_to_store is True


@pytest.mark.parametrize("bad", [{"sys_id": "secret value"}, {"sys_updated_on": "secret-value"}])
def test_servicenow_data_errors_are_retryable_and_value_free(sn_env, bad):
    s, _ = session_with(sn_page(sn_record(**{"sys_id": "a1", **bad})))
    with pytest.raises(http.SourceDataError) as e:
        list(servicenow_tickets(SERVICENOW_TICKET, None, session=s))
    assert not isinstance(e.value, http.SourceConfigError)
    assert e.value.retryable is True and e.value.safe_to_store is True
    assert "secret" not in str(e.value)
