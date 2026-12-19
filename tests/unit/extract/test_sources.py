"""Salesforce / ServiceNow sources with HTTP mocked through a fake requests transport."""

import json
import os
import re
from dataclasses import replace
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlparse

import pytest
import requests
from dlt.common.configuration.providers.toml import StringTomlProvider
from requests.adapters import BaseAdapter

from cem.ingestion.extract import SALESFORCE_ACCOUNT, SERVICENOW_TICKET, http
from cem.ingestion.extract.salesforce import ACCOUNT_FIELDS, salesforce_accounts
from cem.ingestion.extract.servicenow import TICKET_FIELDS, servicenow_tickets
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
    monkeypatch.setattr(http, "_providers", lambda: [], raising=False)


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
    with pytest.raises(http.PagingLoop) as e:
        list(salesforce_accounts(cfg, None, session=s))
    assert e.value.retryable is True  # the source may advance next time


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
    with pytest.raises(http.PagingLoop) as e:
        list(salesforce_accounts(cfg, None, session=s))
    assert e.value.retryable is False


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


# after a data page: the rest of its second, then the later seconds, each empty and then counted
SN_END = [sn_page(), sn_page(), sn_page(), sn_page()]


def counted(request):
    return "sysparm_no_count" not in qs(request)


def test_servicenow_fields_and_cleaning(sn_env):
    cfg = SERVICENOW_TICKET
    s, t = session_with(sn_page(sn_record("a1", closed_at="2026-12-02 10:00:00")), *SN_END)
    raw = list(servicenow_tickets(cfg, None, session=s))
    assert len(t.requests) == 5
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
    ORDERBY<field>; plus sysparm_limit / sysparm_offset / sysparm_fields / sysparm_no_count. Anything
    else (^OR, ^NQ, ...) fails the test, so the client cannot lean on behaviour the real API would not
    provide. ``hidden`` sys_ids model ACLs: they fill the row window and are counted, not returned.
    """

    TERM = re.compile(r"(\w+)(>=|>|=)(.*)")

    def __init__(self, rows, after_request=None, row_cap=None, hidden=()):
        super().__init__()
        self.hidden = set(hidden)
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
        body["result"] = [
            out
            for out, r in zip(body["result"], hit[off : off + lim], strict=True)
            if r["sys_id"] not in self.hidden
        ]
        if self.after_request:
            self.after_request(len(self.requests))
        resp = requests.Response()
        resp.status_code, resp._content, resp.url, resp.request = (
            200,
            json.dumps(body).encode(),
            request.url,
            request,
        )
        if q.get("sysparm_no_count") != ["true"]:
            resp.headers["X-Total-Count"] = str(len(hit))
        return resp

    def close(self):
        pass


def fake_sn(rows, after_request=None, row_cap=None, hidden=()):
    s = requests.Session()
    t = FakeServiceNow(rows, after_request, row_cap, hidden)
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


@pytest.mark.parametrize("name", sorted(GROUP_CASES))
@pytest.mark.parametrize("cap", [1, 3, 4])
def test_servicenow_instance_row_cap_below_page_size_reads_every_row(
    sn_env, monkeypatch, cap, name
):
    """A capped page is not the end, also when the cap cuts a tie group."""
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    spec = GROUP_CASES[name]
    s, _ = fake_sn(sn_rows(spec), row_cap=cap)
    assert pulled(SERVICENOW_TICKET, s) == expected(spec)


def test_servicenow_instance_that_returns_nothing_although_rows_match_fails(sn_env):
    s, t = fake_sn(sn_rows(GROUP_CASES["unique_timestamps"]), row_cap=0)
    with pytest.raises(http.SourceDataError, match="page_size") as e:
        pulled(SERVICENOW_TICKET, s)
    assert "u0" not in str(e.value) and len(t.requests) == 1


def test_servicenow_mid_run_update_under_a_row_cap_inside_a_tie_group(sn_env, monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    spec = GROUP_CASES["group_straddles_boundary"]
    rows = sn_rows(spec)

    def bump(n):  # an already-read row and an unread row of the cut group move later
        if n == 2:
            rows[0]["sys_updated_on"] = stamp(4)
            rows[-2]["sys_updated_on"] = stamp(5)

    s, _ = fake_sn(rows, bump, row_cap=4)
    got = pulled(SERVICENOW_TICKET, s)
    assert {k for _, k in got} == {k for _, k in spec}
    assert got == sorted(got) and len(set(got)) == len(got)


@pytest.mark.parametrize(
    "spec, hidden",
    [
        ([(stamp(i), f"u{i}") for i in range(5)], {"u3", "u4"}),  # hidden tail
        ([(stamp(1), f"g{i:02d}") for i in range(12)], {"g10", "g11"}),  # tail of a tie group
        ([(stamp(i), f"u{i}") for i in range(5)], {f"u{i}" for i in range(5)}),  # everything
    ],
)
def test_servicenow_rows_hidden_by_acl_raise(sn_env, monkeypatch, spec, hidden):
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    s, _ = fake_sn(sn_rows(spec), hidden=hidden)
    with pytest.raises(http.SourceDataError, match="integration user") as e:
        pulled(SERVICENOW_TICKET, s)
    assert not any(k in str(e.value) for k in hidden)


def test_servicenow_rows_seen_by_the_counting_request_are_read(sn_env):
    s, t = session_with(
        sn_page(sn_record("a1")),
        sn_page(),
        (200, {"X-Total-Count": "1"}, {"result": [sn_record("a2")]}),
        *SN_END,
    )
    assert [k for _, k in pulled(SERVICENOW_TICKET, s)] == ["a1", "a2"]
    assert [counted(r) for r in t.requests] == [True, False, True, False, True, False, True]


def test_servicenow_only_the_first_request_and_empty_repeats_are_counted(sn_env, monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    s, t = fake_sn(sn_rows(GROUP_CASES["unique_timestamps"]))
    pulled(SERVICENOW_TICKET, s)
    assert counted(t.requests[0])
    for i, r in enumerate(t.requests[1:], 1):
        if counted(r):  # only the repeat of a query that came back empty
            assert qs(t.requests[i - 1])["sysparm_query"] == qs(r)["sysparm_query"]
        else:
            assert qs(r)["sysparm_no_count"] == ["true"]


@pytest.mark.parametrize(
    "spec, hidden",
    [
        ([(stamp(i), f"u{i}") for i in range(5)], {"u2"}),
        ([(stamp(1), f"g{i:02d}") for i in range(12)] + [(stamp(2), "z1")], {"g03", "g10"}),
    ],
)
def test_servicenow_rows_hidden_in_the_middle_of_a_result_raise(sn_env, monkeypatch, spec, hidden):
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    s, _ = fake_sn(sn_rows(spec), hidden=hidden)
    with pytest.raises(http.SourceDataError, match="integration user") as e:
        pulled(SERVICENOW_TICKET, s)
    assert e.value.retryable is True and not any(k in str(e.value) for k in hidden)


def test_servicenow_rows_added_or_updated_mid_run_do_not_raise(sn_env, monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "2")
    rows = sn_rows([(stamp(i), f"u{i}") for i in range(5)])

    def change(n):
        if n == 1:
            rows[0]["sys_updated_on"] = stamp(8)  # already read
            rows[4]["sys_updated_on"] = stamp(9)  # not yet read
            rows.extend(sn_rows([(stamp(7), "new")]))

    s, _ = fake_sn(rows, change)
    assert {k for _, k in pulled(SERVICENOW_TICKET, s)} == {"u0", "u1", "u2", "u3", "u4", "new"}


def test_servicenow_rows_added_mid_run_do_not_mask_a_hidden_end_of_group(sn_env, monkeypatch):
    """As many rows arrive as are hidden, so the total at the start is reached; the count of the
    empty group query still finds them."""
    monkeypatch.setenv("SOURCES__SERVICENOW__PAGE_SIZE", "10")
    rows = sn_rows([(stamp(1), f"g{i:02d}") for i in range(12)])

    def add(n):
        if n == 1:
            rows.extend(sn_rows([(stamp(2), "n1"), (stamp(3), "n2")]))

    s, _ = fake_sn(rows, add, hidden={"g10", "g11"})
    with pytest.raises(http.SourceDataError, match="integration user"):
        pulled(SERVICENOW_TICKET, s)


@pytest.mark.parametrize("header", [{}, {"X-Total-Count": "junk"}, {"X-Total-Count": "1"}])
def test_servicenow_first_total_missing_bad_or_met_is_not_an_error(sn_env, header):
    s, _ = session_with((200, header, {"result": [sn_record("a1")]}), *SN_END)
    assert len(pulled(SERVICENOW_TICKET, s)) == 1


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
    q = [  # without the counted repeats of an empty query
        qs(r)["sysparm_query"][0] for i, r in enumerate(t.requests) if i == 0 or not counted(r)
    ]
    assert q[0] == "ORDERBYsys_updated_on^ORDERBYsys_id"
    assert q[1] == f"sys_updated_on={stamp(1)}^sys_id>g09^ORDERBYsys_id"
    assert q[2] == f"sys_updated_on={stamp(1)}^sys_id>g19^ORDERBYsys_id"
    later = "ORDERBYsys_updated_on^ORDERBYsys_id"
    assert q[3] == f"sys_updated_on={stamp(1)}^sys_id>g24^ORDERBYsys_id"
    assert q[4] == f"sys_updated_on>{stamp(1)}^{later}"
    assert q[-1] == f"sys_updated_on>{stamp(2)}^{later}"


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
    with pytest.raises(http.PagingLoop) as e:
        list(servicenow_tickets(cfg, None, session=s))
    assert e.value.retryable is False


def test_servicenow_row_without_keyset_raises(sn_env):
    s, _ = session_with(sn_page(sn_record("a1", sys_updated_on="")))
    with pytest.raises(http.SourceDataError):
        list(servicenow_tickets(SERVICENOW_TICKET, None, session=s))


def test_servicenow_sysparm_fields_follow_allow_list(sn_env):
    cfg = SERVICENOW_TICKET
    narrow = replace(cfg, allow=("source_key", "source_updated_at"))
    s, t = session_with(sn_page(), sn_page())
    list(servicenow_tickets(narrow, None, session=s))
    assert qs(t.requests[0])["sysparm_fields"] == ["sys_id,sys_updated_on"]


def test_servicenow_since_query(sn_env):
    cfg = SERVICENOW_TICKET
    s, t = session_with(sn_page(), sn_page())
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
    s, _ = session_with(
        sn_page(sn_record("a1", company={"link": "https://x", "value": "c1"})), *SN_END
    )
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


def test_unexpected_next_url_is_not_retried():
    with pytest.raises(http.UnexpectedNextUrl) as e:
        http.check_host("https://evil.example.invalid/x", "acme.example.invalid")
    assert e.value.retryable is False


# --- configurable source fields ----------------------------------------------------------------

SN_PATTERN = r"[a-z0-9_]+"


def ticket_map():
    return http.field_map("servicenow", "ticket", TICKET_FIELDS, SN_PATTERN)


def test_field_map_uses_the_defaults_when_nothing_is_set():
    assert list(ticket_map().items()) == list(TICKET_FIELDS.items())
    out = http.field_map("salesforce", "account", ACCOUNT_FIELDS, r"[A-Za-z][A-Za-z0-9_]*")
    assert list(out.items()) == list(ACCOUNT_FIELDS.items())


def test_field_map_replaces_a_configured_field(monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_SEVERITY", "u_sev")
    out = ticket_map()
    assert out["u_sev"] == "source_severity" and "severity" not in out
    assert list(out.values()) == list(TICKET_FIELDS.values())  # order kept


def test_field_map_allows_two_fields_to_swap(monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_SEVERITY", "priority")
    monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_PRIORITY", "severity")
    out = ticket_map()
    assert out["priority"] == "source_severity" and out["severity"] == "source_priority"


@pytest.mark.parametrize(
    "name",
    [
        "SOURCE_KEY",  # fixed
        "SOURCE_UPDATED_AT",  # fixed
        "SOURCE_SEVRITY",  # typo
        "ACKNOWLEDGED_AT",  # a CEM name with no default source field
    ],
)
def test_field_map_refuses_a_name_it_cannot_configure(monkeypatch, name):
    monkeypatch.setenv(f"SOURCES__SERVICENOW__TICKET_FIELD_{name}", "u_canary")
    with pytest.raises(http.SourceConfigError, match=f"ticket_field_{name.lower()}") as e:
        ticket_map()
    assert "canary" not in str(e.value)


def test_field_map_refuses_an_env_name_dlt_would_not_read(monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__ticket_field_source_severity", "u_canary")
    with pytest.raises(http.SourceConfigError, match="ticket_field_source_severity") as e:
        ticket_map()
    assert "canary" not in str(e.value)


@pytest.mark.parametrize(
    "key", ["ticket_field_SOURCE_SEVERITY", "Ticket_Field_source_severity", "ticket_field_sevrity"]
)
def test_field_map_refuses_an_unknown_toml_key(monkeypatch, key):
    toml = StringTomlProvider(f'[sources.servicenow]\n{key} = "u_canary"\n')
    monkeypatch.setattr(http, "_providers", lambda: [toml])
    with pytest.raises(http.SourceConfigError, match=key) as e:
        ticket_map()
    assert "canary" not in str(e.value)


def test_field_map_accepts_known_toml_keys_and_other_settings(monkeypatch):
    toml = StringTomlProvider(
        '[sources.servicenow]\nticket_field_source_severity = "u_sev"\npage_size = 5\n'
        '[sources.salesforce]\naccount_field_nope = "x"\n'
    )
    monkeypatch.setattr(http, "_providers", lambda: [toml])
    assert list(ticket_map().values()) == list(TICKET_FIELDS.values())


def test_field_map_does_not_echo_an_unsafe_setting_name(monkeypatch):
    toml = StringTomlProvider('[sources.servicenow]\n"ticket_field_zz canary" = "u_sev"\n')
    monkeypatch.setattr(http, "_providers", lambda: [toml])
    with pytest.raises(http.SourceConfigError, match="ticket_field_") as e:
        ticket_map()
    assert "canary" not in str(e.value)


def test_field_map_ignores_an_empty_unknown_setting(monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_KEY", "")
    assert ticket_map() == TICKET_FIELDS


@pytest.mark.parametrize(
    "bad", ["a b", "a,b", "x^ORsys_id", "u_sev\n", "U_sev", "number", "sys_id"]
)
def test_field_map_refuses_bad_or_repeated_fields(monkeypatch, bad):
    monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_SEVERITY", bad)
    with pytest.raises(http.SourceConfigError, match="ticket_field_source_severity"):
        ticket_map()


def test_field_map_errors_never_quote_the_configured_value(monkeypatch):
    for bad in ("zz canary", "u_canary"):
        monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_SEVERITY", bad)
        monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_PRIORITY", "u_canary")
        with pytest.raises(http.SourceConfigError) as e:
            ticket_map()
        assert "canary" not in str(e.value)


def test_field_map_repeats_are_case_insensitive(monkeypatch):
    # Salesforce field names are: "name" and "Name" are one field
    monkeypatch.setenv("SOURCES__SALESFORCE__ACCOUNT_FIELD_SOURCE_PARENT_KEY", "name")
    with pytest.raises(http.SourceConfigError, match="account_field_source_parent_key"):
        http.field_map("salesforce", "account", ACCOUNT_FIELDS, r"[A-Za-z][A-Za-z0-9_]*")


def test_unconfigured_requests_are_unchanged(sf_env, sn_env):
    s, t = session_with((200, {}, {"done": True, "records": []}))
    list(salesforce_accounts(SALESFORCE_ACCOUNT, None, session=s))
    assert qs(t.requests[0])["q"] == [
        "SELECT Id, Name, ParentId, SystemModstamp FROM Account "
        "WHERE IsDeleted = false ORDER BY SystemModstamp ASC"
    ]
    s, t = session_with(sn_page())
    list(servicenow_tickets(SERVICENOW_TICKET, None, session=s))
    assert qs(t.requests[0])["sysparm_fields"] == [
        "sys_id,number,sys_class_name,state,severity,priority,company,"
        "opened_at,resolved_at,closed_at,sys_updated_on"
    ]


def test_salesforce_configured_field_is_requested_and_emitted(sf_env, monkeypatch):
    monkeypatch.setenv("SOURCES__SALESFORCE__ACCOUNT_FIELD_SOURCE_NAME", "Trading_Name__c")
    record = {**sf_record(ID15), "Trading_Name__c": "Acme Trading"}
    s, t = session_with((200, {}, {"done": True, "records": [record]}))
    raw = list(salesforce_accounts(SALESFORCE_ACCOUNT, None, session=s))
    assert qs(t.requests[0])["q"][0].startswith(
        "SELECT Id, Trading_Name__c, ParentId, SystemModstamp FROM Account "
    )
    assert raw[0]["source_name"] == "Acme Trading"


def test_salesforce_configured_field_case_need_not_match_the_response(sf_env, monkeypatch):
    """SOQL ignores case, and the response spells each key as the org defines it."""
    monkeypatch.setenv("SOURCES__SALESFORCE__ACCOUNT_FIELD_SOURCE_NAME", "trading_name__c")
    record = {**sf_record(ID15), "Trading_Name__c": "Acme Trading"}
    s, _ = session_with((200, {}, {"done": True, "records": [record]}))
    raw = list(salesforce_accounts(SALESFORCE_ACCOUNT, None, session=s))
    assert raw[0]["source_name"] == "Acme Trading"


@pytest.mark.parametrize(
    "value, emitted",
    [({"link": "https://x", "value": "c9"}, "c9"), ("", None), ({"value": ""}, None)],
)
def test_servicenow_configured_field_is_requested_and_cleaned(sn_env, monkeypatch, value, emitted):
    monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_COMPANY_KEY", "u_customer")
    s, t = session_with(sn_page(sn_record("a1", u_customer=value)), *SN_END)
    raw = list(servicenow_tickets(SERVICENOW_TICKET, None, session=s))
    fields = qs(t.requests[0])["sysparm_fields"][0].split(",")
    assert "u_customer" in fields and "company" not in fields
    assert raw[0]["source_company_key"] == emitted


def test_a_field_dropped_from_the_allow_list_stays_dropped(sn_env, sf_env, monkeypatch):
    monkeypatch.setenv("SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_SEVERITY", "u_sev")
    monkeypatch.setenv("SOURCES__SALESFORCE__ACCOUNT_FIELD_SOURCE_NAME", "Trading_Name__c")
    narrow = ("source_key", "source_updated_at")
    s, t = session_with(sn_page())
    list(servicenow_tickets(replace(SERVICENOW_TICKET, allow=narrow), None, session=s))
    assert qs(t.requests[0])["sysparm_fields"] == ["sys_id,sys_updated_on"]
    s, t = session_with((200, {}, {"done": True, "records": []}))
    list(salesforce_accounts(replace(SALESFORCE_ACCOUNT, allow=narrow), None, session=s))
    assert qs(t.requests[0])["q"][0].startswith("SELECT Id, SystemModstamp FROM ")


@pytest.mark.parametrize(
    "setting, source, cfg, bad",
    [
        (
            "SOURCES__SALESFORCE__ACCOUNT_FIELD_SOURCE_NAME",
            salesforce_accounts,
            SALESFORCE_ACCOUNT,
            "Name FROM Contact",
        ),
        (
            "SOURCES__SALESFORCE__ACCOUNT_FIELD_SOURCE_NAME",
            salesforce_accounts,
            SALESFORCE_ACCOUNT,
            "_x",
        ),
        (
            "SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_STATUS",
            servicenow_tickets,
            SERVICENOW_TICKET,
            "state,caller_id",
        ),
    ],
)
def test_sources_refuse_a_bad_field_when_called(
    sf_env, sn_env, monkeypatch, setting, source, cfg, bad
):
    monkeypatch.setenv(setting, bad)
    with pytest.raises(http.SourceConfigError) as e:
        source(cfg, None)  # not iterated: nothing is requested
    assert bad not in str(e.value)


# --- stopping between pages --------------------------------------------------------------------


def test_salesforce_stop_between_pages_requests_no_further_page(sf_env):
    import threading

    from cem.ingestion.extract.stop import ExtractStopped

    def page(n, more=True):
        body = {"done": not more, "records": [sf_record(f"00100000000000{n}AAA")]}
        if more:
            body["nextRecordsUrl"] = f"/services/data/v62.0/query/01g-{n}"
        return (200, {}, body)

    s, t = session_with(page(1), page(2), page(3, more=False))
    stop = threading.Event()
    got = []
    with pytest.raises(ExtractStopped):
        for rec in salesforce_accounts(SALESFORCE_ACCOUNT, None, session=s, stop=stop):
            got.append(rec)
            stop.set()  # stopped while page 1 is being consumed
    assert len(got) == 1 and len(t.requests) == 1  # page 2 was never requested


def test_servicenow_stop_between_pages_requests_no_further_page(sn_env):
    import threading

    from cem.ingestion.extract.stop import ExtractStopped

    s, t = session_with(sn_page(sn_record("a1")), sn_page(sn_record("a2")), *SN_END)
    stop = threading.Event()
    got = []
    with pytest.raises(ExtractStopped):
        for rec in servicenow_tickets(SERVICENOW_TICKET, None, session=s, stop=stop):
            got.append(rec)
            stop.set()
    assert len(got) == 1 and len(t.requests) == 1
