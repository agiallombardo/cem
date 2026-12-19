"""ServiceNow sources (tickets, alerts, security incidents, MSS cases): Table API (`/api/now/table/<table>`), keyset-paged, via dlt's
RESTClient.

Records are emitted with CEM names, only for fields the feed allow-lists; `sysparm_fields` lists
exactly the source fields behind those names. Values are raw (display value off, reference links
excluded), so the company reference is a sys_id. Blank values become None. Timestamps arrive as UTC
'YYYY-MM-DD HH:MM:SS'; ``transform.to_row`` converts them, so a malformed one rejects its row only.

Paging is by keyset, not offset, using AND-only encoded queries (no `^OR`) and sysparm_offset=0
always. Rows are totally ordered by (sys_updated_on, sys_id). A normal page asks
`sys_updated_on>=<since>` (first page) or `sys_updated_on><T>` (after a finished group), ordered by
both fields. Any page may end inside a timestamp group, so after every page the client pages THROUGH
that group with `sys_updated_on=<T>^sys_id><S>^ORDERBYsys_id` (S = last sys_id read) until it is
empty, and only then moves on with `sys_updated_on><T>`. A short page is never taken as the end (the
instance's row limit may be below page_size): paging ends only on an empty normal query. The size of
a tie group therefore does not matter. No row is read twice except one updated mid-run (it moves
later in the order: read again, never skipped; the payload hash absorbs the repeat).

Only the first request of an extract is counted; its X-Total-Count is the number of rows that must
be read: fewer distinct sys_ids at the end (rows hidden by ACL, or deleted mid-run) raises
SourceDataError. Later pages are requested with sysparm_no_count=true. Each later empty response is
also checked by repeating that query once with counting: rows returned continue the paging; no rows
although X-Total-Count says some match raises SourceDataError. That catches what the first total
cannot: rows hidden at the end of a query while rows added mid-run make up the number. Hidden rows in the middle of a result can
still be made up for in that way; the integration user must be able to read every matching row. A
row without a usable keyset raises SourceDataError too; all of these are retryable. A row that does
not advance the keyset raises a retryable PagingLoop; more than max_pages queries (across groups) a
non-retryable one.

Settings (dlt config / secrets, section `sources.servicenow`): base_url (instance https URL), table
(default `incident`, [a-z0-9_]+), page_size (1..10000, default 1000), max_pages (default 100000),
and either access_token or username + password; ticket_field_<CEM name> reads a CEM name from
another task field (see ``http.field_map``). The integration user's time zone MUST be UTC: the
`sys_updated_on` filter is interpreted in it. The filter is `>=` (the boundary row is re-read; the
payload hash makes that free).

Alerts are read from `em_alert` and security incidents from `sn_si_incident`. MSS cases are read from
`mss_case_table` (default `sn_customerservice_case`); `mss_case_query` is an optional encoded query
(see ``check_filter``) ANDed to every one of their requests. ticket_field_ above has one counterpart
per feed: alert_field_, security_incident_field_, mss_case_field_.

`<entity>_initial_since` (an ISO date, or a UTC datetime; never in the future) bounds a run that has
no watermark, which otherwise reads the whole table. A watermark, stored or given, wins.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

from cem.ingestion.extract import http
from cem.ingestion.extract.feeds import FeedConfig
from cem.ingestion.extract.stop import check_stop

SECTION = "servicenow"
DEFAULT_TABLE = "incident"
DEFAULT_PAGE_SIZE = 1000

# ServiceNow task field -> CEM name.
TICKET_FIELDS = {
    "sys_id": "source_key",
    "number": "source_number",
    "sys_class_name": "source_class",
    "state": "source_status",
    "severity": "source_severity",
    "priority": "source_priority",
    "company": "source_company_key",
    "opened_at": "opened_at",
    "resolved_at": "resolved_at",
    "closed_at": "closed_at",
    "sys_updated_on": "source_updated_at",
}

# em_alert field -> CEM name. No node, resource or message: host names and free text.
ALERT_FIELDS = {
    "sys_id": "source_key",
    "number": "source_number",
    "state": "source_status",
    "severity": "source_severity",
    "source": "source_tool",
    "incident": "source_incident_key",
    "cmdb_ci": "source_ci_key",
    "initial_remote_time": "first_event_at",
    "closed_at": "closed_at",
    "sys_updated_on": "source_updated_at",
}

ALERT_TABLE = "em_alert"
SECURITY_INCIDENT_TABLE = "sn_si_incident"
DEFAULT_MSS_CASE_TABLE = "sn_customerservice_case"
_TABLE = r"[a-z0-9_]+"
MAX_FILTER_LENGTH = 2000
# One condition of an encoded query. Field names are lower case, so the upper-case keywords that
# would break keyset paging (NQ, ORDERBY, GROUPBY, EQ) cannot be read as a condition.
_CONDITION = re.compile(
    r"(?:OR)?[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)*"
    r"(?:(?:!=|>=|<=|=|>|<|IN|NOT IN|LIKE|NOT LIKE|STARTSWITH|ENDSWITH)[^^]*|ISEMPTY|ISNOTEMPTY)"
)

_TS = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")
_ID = re.compile(r"[A-Za-z0-9_-]+")
_HEX_ID = re.compile(r"[0-9a-f]{32}")
_INITIAL_SINCE = re.compile(r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}(?:Z|\+00:00))?", re.ASCII)
ORDER = "ORDERBYsys_updated_on^ORDERBYsys_id"


def check_filter(name: str, value: str) -> str:
    """An operator's encoded query: conditions joined by ``^`` (AND) or ``^OR``, nothing else.
    ``^OR`` binds to the condition before it, so the paging conditions ANDed after it still apply to
    every row. Script values (``javascript:``) are refused."""
    conditions = value.split("^")
    if (
        len(value) > MAX_FILTER_LENGTH
        or not value.isprintable()
        or "javascript:" in value.lower()
        or conditions[0].startswith("OR")
        or not all(_CONDITION.fullmatch(c) for c in conditions)
    ):
        raise http.SourceConfigError(f"sources.{SECTION}.{name} has an invalid format")
    return value


def _initial_since(entity: str) -> datetime | None:
    """The `<entity>_initial_since` setting, checked even when a watermark makes it unused."""
    name = f"{entity}_initial_since"
    raw = http.setting(SECTION, name)
    if raw is None:
        return None
    error = http.SourceConfigError(
        f"sources.{SECTION}.{name} must be an ISO date or UTC datetime that is not in the future"
    )
    if not _INITIAL_SINCE.fullmatch(raw):
        raise error
    try:
        value = datetime.fromisoformat(raw)
    except ValueError:
        raise error from None
    value = value if value.tzinfo else value.replace(tzinfo=UTC)  # a date: midnight UTC
    if value > datetime.now(UTC):
        raise error
    return value


def _seen_key(sys_id: str) -> bytes | str:
    """A sys_id as held until the end of an extract: the usual 32 lower-case hex characters as 16
    bytes (millions are kept), anything else unchanged."""
    return bytes.fromhex(sys_id) if _HEX_ID.fullmatch(sys_id) else sys_id


def _join(*parts: str | None) -> str:
    return "^".join(part for part in parts if part)


def build_query(lower: str | None, inclusive: bool = True, where: str | None = None) -> str:
    """Encoded query: rows at (inclusive) or after `lower` ('YYYY-MM-DD HH:MM:SS', validated),
    matching `where` (checked by ``check_filter``)."""
    bound = None if lower is None else f"sys_updated_on{'>=' if inclusive else '>'}{lower}"
    return _join(where, bound, ORDER)


def build_group_query(ts: str, after_sys_id: str, where: str | None = None) -> str:
    """Rest of one timestamp group: same second, sys_id after the last one read (both validated)."""
    return _join(where, f"sys_updated_on={ts}", f"sys_id>{after_sys_id}", "ORDERBYsys_id")


def _auth() -> Any:
    from dlt.sources.helpers.rest_client.auth import BearerTokenAuth, HttpBasicAuth

    token = http.secret(SECTION, "access_token")
    if token is not None:
        return BearerTokenAuth(token)
    creds = http.require_all(SECTION, ("username", "password"))
    return HttpBasicAuth(creds["username"], creds["password"])


def _total(response: Any) -> int:
    """Rows matching the query according to X-Total-Count; 0 when absent or unreadable."""
    try:
        return int(response.headers.get("X-Total-Count", ""))
    except ValueError:
        return 0


def _value(v: Any) -> Any:
    """A raw field value: '' -> None; a reference object (links not excluded) -> its value."""
    if isinstance(v, dict):
        v = v.get("value")
    return None if v == "" else v


def _records(
    cfg: FeedConfig,
    since: datetime | None,
    table: str,
    defaults: dict[str, str],
    session: Any,
    where: str | None = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    """Rows of `table` matching `where` updated since `since`, as CEM-named dicts; when `since` is
    None, since `<entity>_initial_since`, or all without that setting. Settings are validated when
    called, not on first iteration. `stop`, when set, aborts the extract before the next request
    (ExtractStopped)."""
    from dlt.sources.helpers.rest_client.client import RESTClient
    from dlt.sources.helpers.rest_client.paginators import SinglePagePaginator

    base_url = http.require_base_url(SECTION)
    auth = _auth()
    page_size = http.int_setting(SECTION, "page_size", DEFAULT_PAGE_SIZE, 1, http.MAX_PAGE_SIZE)
    page_cap = http.max_pages(SECTION)
    fields = http.field_map(SECTION, cfg.entity, defaults, r"[a-z0-9_]+")
    wanted = {sn: cem for sn, cem in fields.items() if cem in cfg.allow}
    for needed in ("sys_id", "sys_updated_on"):
        if needed not in wanted:
            raise http.SourceConfigError(f"feed allow-list must include {defaults[needed]!r}")
    initial = _initial_since(cfg.entity)
    start = initial if since is None else http.as_utc(since)
    lower0 = start.strftime("%Y-%m-%d %H:%M:%S") if start is not None else None
    client = RESTClient(
        base_url=base_url,
        auth=auth,
        session=session,
        data_selector="result",
        paginator=SinglePagePaginator(),
    )

    def fetch(query: str, *, count: bool = False) -> tuple[list[Any], int]:
        """The rows of one request; with `count`, also the number of rows matching the query."""
        params = {
            "sysparm_query": query,
            "sysparm_fields": ",".join(wanted),
            "sysparm_limit": page_size,
            "sysparm_offset": 0,
            "sysparm_display_value": "false",
            "sysparm_exclude_reference_link": "true",
        }
        if not count:
            params["sysparm_no_count"] = "true"  # counting every page is quadratic at the source
        rows: list[Any] = []
        total = 0
        for page in client.paginate(f"/api/now/table/{table}", params=params):
            rows.extend(page)
            if count:
                total = _total(page.response)
        return rows, total

    def records() -> Iterator[dict[str, Any]]:
        last: tuple[str, str] | None = None
        lower, inclusive = lower0, True
        group_ts: str | None = None  # set while paging through one timestamp group
        seen: set[bytes | str] = set()
        expected = 0  # rows matching when the extract started
        for request in range(page_cap):
            check_stop(stop)
            if group_ts is None or last is None:
                query = build_query(lower, inclusive, where)
            else:
                query = build_group_query(group_ts, last[1], where)
            first = request == 0
            rows, total = fetch(query, count=first)
            if first:
                expected = total  # 0 when the header is absent or unreadable
            if not rows:
                if not first:
                    rows, total = fetch(query, count=True)
                if not rows:
                    if total > 0:
                        raise http.SourceDataError(
                            "ServiceNow returned no rows although rows match (X-Total-Count): "
                            "check the integration user can read every matching row, or lower "
                            "sources.servicenow.page_size"
                        )
                    if group_ts is None or last is None:
                        break  # nothing left
                    group_ts, lower, inclusive = None, last[0], False  # group done: later seconds
                    continue
            for rec in rows:
                ts, sid = _value(rec.get("sys_updated_on")), _value(rec.get("sys_id"))
                if not (
                    isinstance(ts, str)
                    and _TS.fullmatch(ts)
                    and isinstance(sid, str)
                    and _ID.fullmatch(sid)
                ):
                    raise http.SourceDataError(
                        "ServiceNow row lacks a usable sys_updated_on / sys_id"
                    )
                if (last is not None and (ts, sid) <= last) or (
                    group_ts is not None and ts != group_ts
                ):
                    raise http.PagingLoop("ServiceNow paging did not advance")
                last = (ts, sid)
                seen.add(_seen_key(sid))
                yield {cem: _value(rec.get(sn)) for sn, cem in wanted.items()}
            if last is not None:  # any page may end inside a timestamp group
                group_ts = last[0]
        else:
            raise http.PagingLoop("page cap reached", retryable=False)
        if len(seen) < expected:
            raise http.SourceDataError(
                "ServiceNow returned fewer rows than matched when the extract started "
                "(X-Total-Count): check the integration user can read every matching row"
            )

    return records()


def servicenow_tickets(
    cfg: FeedConfig,
    since: datetime | None,
    *,
    session: Any = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    """Tickets from the `table` setting. `session` is a test seam (here and below)."""
    table = http.require_pattern(
        SECTION, "table", http.setting(SECTION, "table") or DEFAULT_TABLE, _TABLE
    )
    return _records(cfg, since, table, TICKET_FIELDS, session, stop=stop)


def servicenow_alerts(
    cfg: FeedConfig,
    since: datetime | None,
    *,
    session: Any = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    return _records(cfg, since, ALERT_TABLE, ALERT_FIELDS, session, stop=stop)


def servicenow_security_incidents(
    cfg: FeedConfig,
    since: datetime | None,
    *,
    session: Any = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    return _records(cfg, since, SECURITY_INCIDENT_TABLE, TICKET_FIELDS, session, stop=stop)


def servicenow_mss_cases(
    cfg: FeedConfig,
    since: datetime | None,
    *,
    session: Any = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    table = http.require_pattern(
        SECTION,
        "mss_case_table",
        http.setting(SECTION, "mss_case_table") or DEFAULT_MSS_CASE_TABLE,
        _TABLE,
    )
    where = http.setting(SECTION, "mss_case_query")
    if where is not None:
        where = check_filter("mss_case_query", where)
    return _records(cfg, since, table, TICKET_FIELDS, session, where, stop)
