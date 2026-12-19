"""Salesforce sources (Account, Opportunity, OpportunityLineItem, Product2): SOQL against `queryAll`, paged by `nextRecordsUrl`, via dlt's
RESTClient.

Records are emitted with CEM names, only for fields the feed allow-lists. Salesforce IDs and
timestamps are NOT normalised here: ``transform.to_row`` does that once, so a malformed value rejects
its one row instead of failing the run.

Deletions: this source never reports them. The query excludes deleted records (`IsDeleted = false`,
still on the `queryAll` endpoint); they are detected only by their absence from a complete
full_compare.

The `since` filter is `SystemModstamp >= <since>` (whole seconds): same-second records are re-read
and the payload hash absorbs the repeat.

Settings (dlt config / secrets, section `sources.salesforce`): base_url (my-domain https URL),
api_version (default v62.0), and either access_token or client_id + client_secret (OAuth
client-credentials flow against <base_url>/services/oauth2/token), and <entity>_field_<CEM name>
(entity: account, opportunity, opportunity_line, product) to read a CEM name from another field of
that object (see ``http.field_map``).
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from datetime import datetime
from typing import Any
from urllib.parse import urlparse

from cem.ingestion.extract import http
from cem.ingestion.extract.feeds import FeedConfig
from cem.ingestion.extract.stop import check_stop

SECTION = "salesforce"
DEFAULT_API_VERSION = "v62.0"

# Salesforce Account field -> CEM name.
ACCOUNT_FIELDS = {
    "Id": "source_key",
    "Name": "source_name",
    "ParentId": "source_parent_key",
    "SystemModstamp": "source_updated_at",
}


# Opportunity: no Name (it may hold a person's name), no amount, no owner.
OPPORTUNITY_FIELDS = {
    "Id": "source_key",
    "AccountId": "source_account_key",
    "Type": "source_type",
    "StageName": "source_stage",
    "IsClosed": "is_closed",
    "IsWon": "is_won",
    "CloseDate": "close_date",
    "SystemModstamp": "source_updated_at",
}
OPPORTUNITY_LINE_FIELDS = {
    "Id": "source_key",
    "OpportunityId": "source_opportunity_key",
    "Product2Id": "source_product_key",
    "Quantity": "quantity",
    "ServiceDate": "service_date",
    "SystemModstamp": "source_updated_at",
}
PRODUCT_FIELDS = {
    "Id": "source_key",
    "Name": "source_name",
    "ProductCode": "source_code",
    "Family": "source_family",
    "IsActive": "is_active",
    "SystemModstamp": "source_updated_at",
}


def build_soql(fields: list[str], since: datetime | None, sobject: str = "Account") -> str:
    """SOQL for one object's pull: the object is our own constant, fields are our own constants or
    pattern-checked settings; `since` is an aware UTC datetime."""
    where = ["IsDeleted = false"]
    if since is not None:
        where.append(f"SystemModstamp >= {since.strftime('%Y-%m-%dT%H:%M:%SZ')}")
    return (
        f"SELECT {', '.join(fields)} FROM {sobject} "  # noqa: S608 - checked names and a datetime
        f"WHERE {' AND '.join(where)} ORDER BY SystemModstamp ASC"
    )


def _auth(base_url: str) -> Any:
    from dlt.sources.helpers.rest_client.auth import BearerTokenAuth, OAuth2ClientCredentials

    token = http.secret(SECTION, "access_token")
    if token is not None:
        return BearerTokenAuth(token)
    creds = http.require_all(SECTION, ("client_id", "client_secret"))
    return OAuth2ClientCredentials(
        access_token_url=f"{base_url}/services/oauth2/token",
        client_id=creds["client_id"],
        client_secret=creds["client_secret"],
    )


def _records(
    cfg: FeedConfig,
    since: datetime | None,
    sobject: str,
    defaults: dict[str, str],
    session: Any,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    """Records of `sobject` changed since `since` (all when None), as CEM-named dicts. `stop`, when
    set, aborts the extract between pages (ExtractStopped).

    Settings are validated when called (before the first request), not on first iteration.
    """
    from dlt.sources.helpers.rest_client.client import RESTClient

    base_url = http.require_base_url(SECTION)
    auth = _auth(base_url)
    version = http.require_pattern(
        SECTION,
        "api_version",
        http.setting(SECTION, "api_version") or DEFAULT_API_VERSION,
        r"v\d+\.\d",
    )
    fields = http.field_map(SECTION, cfg.entity, defaults, r"[A-Za-z][A-Za-z0-9_]*")
    wanted = {sf: cem for sf, cem in fields.items() if cem in cfg.allow}
    for needed in ("Id", "SystemModstamp"):
        if needed not in wanted:
            raise http.SourceConfigError(f"feed allow-list must include {defaults[needed]!r}")
    soql = build_soql(list(wanted), http.as_utc(since), sobject)
    client = RESTClient(
        base_url=base_url,
        auth=auth,
        session=session,
        data_selector="records",
        paginator=http.same_host_paginator(
            "nextRecordsUrl", urlparse(base_url).netloc, http.max_pages(SECTION)
        ),
    )

    def records() -> Iterator[dict[str, Any]]:
        pages = iter(client.paginate(f"/services/data/{version}/queryAll", params={"q": soql}))
        while True:
            check_stop(stop)  # before every request: the next page is requested by ``next``
            page = next(pages, None)
            if page is None:
                return
            for rec in page:
                # SOQL ignores case, but the response spells each key as the org defines it
                by_name = {key.lower(): value for key, value in rec.items()}
                yield {cem: by_name.get(sf.lower()) for sf, cem in wanted.items()}

    return records()


def salesforce_accounts(
    cfg: FeedConfig,
    since: datetime | None,
    *,
    session: Any = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    """Account records. `session` is a test seam (here and below)."""
    return _records(cfg, since, "Account", ACCOUNT_FIELDS, session, stop)


def salesforce_opportunities(
    cfg: FeedConfig,
    since: datetime | None,
    *,
    session: Any = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    return _records(cfg, since, "Opportunity", OPPORTUNITY_FIELDS, session, stop)


def salesforce_opportunity_lines(
    cfg: FeedConfig,
    since: datetime | None,
    *,
    session: Any = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    return _records(cfg, since, "OpportunityLineItem", OPPORTUNITY_LINE_FIELDS, session, stop)


def salesforce_products(
    cfg: FeedConfig,
    since: datetime | None,
    *,
    session: Any = None,
    stop: threading.Event | None = None,
) -> Iterator[dict[str, Any]]:
    return _records(cfg, since, "Product2", PRODUCT_FIELDS, session, stop)
