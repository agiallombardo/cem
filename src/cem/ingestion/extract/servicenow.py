"""ServiceNow ticket source: Table API (`/api/now/table/<table>`), keyset-paged, via dlt's
RESTClient.

Records are emitted with CEM names, only for fields the feed allow-lists; `sysparm_fields` lists
exactly the source fields behind those names. Values are raw (display value off, reference links
excluded), so the company reference is a sys_id. Blank values become None. Timestamps arrive as UTC
'YYYY-MM-DD HH:MM:SS'; ``transform.to_row`` converts them, so a malformed one rejects its row only.

Paging is by keyset, not offset, using AND-only encoded queries (no `^OR`) and sysparm_offset=0
always. Rows are totally ordered by (sys_updated_on, sys_id). A normal page asks
`sys_updated_on>=<since>` (first page) or `sys_updated_on><T>` (after a finished group), ordered by
both fields. A full page may end inside a timestamp group, so the client then pages THROUGH that
group with `sys_updated_on=<T>^sys_id><S>^ORDERBYsys_id` (S = last sys_id read) until a short page,
and only then moves on with `sys_updated_on><T>`. The size of a tie group therefore does not matter.
No row is read twice except one updated mid-run (it moves later in the order: read again, never
skipped; the payload hash absorbs the repeat). Paging stops on a short page; a row that does not
advance the keyset, or more than max_pages requests in all (across groups), raises PagingLoop. A
short page whose X-Total-Count says more rows match than it returned (page_size above the instance's
row limit) raises SourceDataError, as does a row without a usable keyset; both are retryable.

Settings (dlt config / secrets, section `sources.servicenow`): base_url (instance https URL), table
(default `incident`, [a-z0-9_]+), page_size (1..10000, default 1000), max_pages (default 100000),
and either access_token or username + password. The integration user's time zone MUST be UTC: the
`sys_updated_on` filter is interpreted in it. The filter is `>=` (the boundary row is re-read; the
payload hash makes that free).
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import datetime
from typing import Any

from cem.ingestion.extract import http
from cem.ingestion.extract.feeds import FeedConfig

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

_TS = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")
_ID = re.compile(r"[A-Za-z0-9_-]+")
ORDER = "ORDERBYsys_updated_on^ORDERBYsys_id"


def build_query(lower: str | None, inclusive: bool = True) -> str:
    """Encoded query: rows at (inclusive) or after `lower` ('YYYY-MM-DD HH:MM:SS', validated)."""
    if lower is None:
        return ORDER
    return f"sys_updated_on{'>=' if inclusive else '>'}{lower}^{ORDER}"


def build_group_query(ts: str, after_sys_id: str) -> str:
    """Rest of one timestamp group: same second, sys_id after the last one read (both validated)."""
    return f"sys_updated_on={ts}^sys_id>{after_sys_id}^ORDERBYsys_id"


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


def servicenow_tickets(
    cfg: FeedConfig, since: datetime | None, *, session: Any = None
) -> Iterator[dict[str, Any]]:
    """Tickets updated since `since` (all when None), as CEM-named dicts. `session` is a test
    seam. Settings are validated when called, not on first iteration."""
    from dlt.sources.helpers.rest_client.client import RESTClient
    from dlt.sources.helpers.rest_client.paginators import SinglePagePaginator

    base_url = http.require_base_url(SECTION)
    auth = _auth()
    table = http.require_pattern(
        SECTION, "table", http.setting(SECTION, "table") or DEFAULT_TABLE, r"[a-z0-9_]+"
    )
    page_size = http.int_setting(SECTION, "page_size", DEFAULT_PAGE_SIZE, 1, http.MAX_PAGE_SIZE)
    page_cap = http.max_pages(SECTION)
    wanted = {sn: cem for sn, cem in TICKET_FIELDS.items() if cem in cfg.allow}
    for needed in ("sys_id", "sys_updated_on"):
        if needed not in wanted:
            raise http.SourceConfigError(f"feed allow-list must include {TICKET_FIELDS[needed]!r}")
    start = http.as_utc(since)
    lower0 = start.strftime("%Y-%m-%d %H:%M:%S") if start is not None else None
    client = RESTClient(
        base_url=base_url,
        auth=auth,
        session=session,
        data_selector="result",
        paginator=SinglePagePaginator(),
    )

    def fetch(query: str) -> list[Any]:
        params = {
            "sysparm_query": query,
            "sysparm_fields": ",".join(wanted),
            "sysparm_limit": page_size,
            "sysparm_offset": 0,
            "sysparm_display_value": "false",
            "sysparm_exclude_reference_link": "true",
        }
        rows: list[Any] = []
        total = 0
        for page in client.paginate(f"/api/now/table/{table}", params=params):
            rows.extend(page)
            total = _total(page.response)
        if len(rows) < page_size and total > len(rows):  # a capped page is not the end
            raise http.SourceDataError(
                "ServiceNow returned a short page although more rows match (X-Total-Count): lower "
                "sources.servicenow.page_size to the instance row limit or below, and check the "
                "integration user can read every matching row"
            )
        return rows

    def records() -> Iterator[dict[str, Any]]:
        last: tuple[str, str] | None = None
        lower, inclusive = lower0, True
        group_ts: str | None = None  # set while paging through one timestamp group
        for _ in range(page_cap):
            if group_ts is None or last is None:
                query = build_query(lower, inclusive)
            else:
                query = build_group_query(group_ts, last[1])
            rows = fetch(query)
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
                yield {cem: _value(rec.get(sn)) for sn, cem in wanted.items()}
            if len(rows) >= page_size and last is not None:  # it may end inside a timestamp group
                group_ts = last[0]
            elif group_ts is None or last is None:
                return  # a short normal page is the end
            else:
                group_ts, lower, inclusive = None, last[0], False  # group done: later seconds
        raise http.PagingLoop("page cap reached")

    return records()
