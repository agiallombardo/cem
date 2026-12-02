"""TEMPLATE loader: pulls pages of JSON from an HTTP endpoint. Copy it for a real source.

This is not a real source. ``source_system`` 'example_http' must exist in ``core.source_system``
and a ``landing.feed`` row must register ('example_http', 'items') before it can run.

Contract with the (imaginary) endpoint, ``GET <CEM_EXAMPLE_HTTP_URL>?page=N`` plus optional
``updated_since=<iso>`` (live jobs) or ``updated_from`` / ``updated_until`` (backfill chunk). A query
string already in the configured URL (``?tenant=1``) is kept and merged: the loader's own parameters
(``page`` and the ones above) win on a name clash::

    {
        "items": [
            {
                "id": "A-1",
                "name": "...",
                "status": "...",
                "updated_at": "2026-11-27T10:00:00Z",
                "notes": "free text we must NOT store",
            }
        ],
        "next_page": 2 | null,
    }

Credentials never go in the URL (URLs reach logs and error text): the token is sent in an
``Authorization: Bearer`` header taken from settings (``example_http_token``, a secret). A URL that
carries userinfo or a credential-looking query parameter is refused. A response is read through a
byte limit (``MAX_RESPONSE_BYTES``). An item that cannot be parsed is reported in ``Page.rejects``
(it lands in ``rejected_row``); it never fails the page, with one exception: a body nested deeper than the JSON parser can go (about 10,000 levels) is not valid JSON for it, so that page fails with a ``ResponseError`` on every run.

A loader is STATELESS between pages: the ``page_token`` is ``"<page>|<iso>"`` (a bare ``"<page>"``
is still accepted by this version; the change is FORWARD-ONLY: an older worker cannot read a
``"<page>|<iso>"`` token, so drain or replace every worker before a paged job continues) and the
cursor reached is returned in ``Page.watermark``, so a crashed job resumes at the last committed page. The ``<iso>`` is the clock read BEFORE the pass's first request; it
travels in the token, so every page of the pass is capped by the same instant. An item dated after it
is still loaded but never advances the cursor (never clamped: a clamped value would match every
later ``updated_since`` and push the cursor past real changes on every run). Without this a change
made between page 1 and page 3 could move the cursor past a change page 1 had already read.

The cursor stored is the true high-water mark: a live job never stores less than the cursor it
started from. ONE overlap (``ExampleHttpLoader.query_overlap``, 5 minutes by default, ``timedelta(0)``
turns it off) is subtracted when the ``updated_since`` query value is built, never when the cursor is
stored, so a late-committed item (stamped a little before the cursor) and an item stamped exactly at
the cursor against an exclusive ``updated_since`` are both asked for again. It has a cost: the hash
dedupe skips an unchanged row's new version, but the window is re-read and its unchanged rows are
locked and logged by the upsert on every run, and a rejected item inside it is rejected again on
every run while the cursor stands still: it adds no row to ``rejected_row`` (the open one for that key and reason stays), but
each run counts it in ``rows_rejected``. An item that lands later than the overlap after its own
timestamp can still be missed.

DO NOT USE OFFSET / PAGE-NUMBER PAGING FOR A DELTA LOAD OF A SET THAT IS BEING UPDATED. This template
pages by number only because its imaginary endpoint is simple. When the source sorts by
``updated_at`` (or any field that changes), an item updated between two pages moves to the front and
pushes another item across the page boundary, so that item is never seen in this pass, and it can
stay unseen run after run. The overlap above does not help. A real loader needs a keyset cursor
(``updated_at`` plus id after the last item seen) or a snapshot cursor the source holds still for the
pass, and a ``next_page`` the source stops on only when it is really done.

PII / content rule (spec section 11): strip content and personal data BEFORE returning records.
Do it with an allow-list (``ALLOWED_FIELDS``), never a deny-list: a new field upstream must not
start flowing into CEM by accident. Review the list per source.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar
from urllib.parse import parse_qsl, urlsplit

import httpx

from cem.config import Settings, get_settings
from cem.ingestion.base import FetchContext, Loader, Page, SourceRecord, SourceReject
from cem.ingestion.errors import LoaderConfigError
from cem.ingestion.registry import register
from cem.ingestion.session import ResponseError, SourceSession

__all__ = ["ExampleHttpLoader", "LoaderConfigError", "ResponseError"]

#: Only these fields reach CEM. Everything else (notes, descriptions, people) is dropped here.
ALLOWED_FIELDS = ("name", "status", "updated_at")

#: A response bigger than this fails the page (streamed with a byte limit, not read whole first).
MAX_RESPONSE_BYTES = 20 * 1024 * 1024

#: Default of ``ExampleHttpLoader.query_overlap`` (see there for what it costs).
QUERY_OVERLAP = timedelta(minutes=5)

#: Longest source key stored (matches the runner's limit).
_MAX_KEY_LENGTH = 512

#: Query parameters that look like credentials; the URL setting must not carry any.
_SECRET_PARAMS = frozenset(
    {
        "api_key",
        "apikey",
        "key",
        "token",
        "access_token",
        "auth",
        "password",
        "secret",
        "sig",
        "code",
        "client_secret",
        "signature",
        "subscription_key",
        "x_api_key",
    }
)


class _Overlong:
    """Stands in for an integer too long for Python to parse (its digit limit): it rejects the item
    that holds it, where a ``ValueError`` out of ``json.loads`` would fail the whole page."""


def _parse_int(text: str) -> int | _Overlong:
    try:
        return int(text)
    except ValueError:
        return _Overlong()


def _holds_overlong(value: object) -> bool:
    """Whether the value holds an ``_Overlong`` anywhere. Iterative (an explicit stack): the JSON
    parser accepts nesting far deeper than Python's recursion limit."""
    stack = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, _Overlong):
            return True
        if isinstance(current, dict):
            stack.extend(current.values())
        elif isinstance(current, list):
            stack.extend(current)
    return False


def _max_instant(current: str | None, candidate: datetime | None) -> str | None:
    if candidate is None:
        return current
    if current is None or datetime.fromisoformat(current) < candidate:
        return candidate.isoformat()
    return current


async def _get_json(
    session: SourceSession, url: str, params: dict[str, Any], headers: dict[str, str]
) -> dict[str, Any]:
    """GET under the session's concurrency cap, rate limit and total deadline, reading at most
    MAX_RESPONSE_BYTES."""
    # copy_merge_params keeps the configured URL's own query string (``params=`` would replace it).
    target = httpx.URL(url).copy_merge_params(params)
    raw = await session.read_bounded("GET", target, max_bytes=MAX_RESPONSE_BYTES, headers=headers)
    try:
        body = json.loads(raw, parse_int=_parse_int)
    except (ValueError, RecursionError):  # RecursionError: nested deeper than the parser can go
        raise ResponseError("response is not valid JSON") from None
    if not isinstance(body, dict) or not isinstance(body.get("items"), list):
        raise ResponseError("response has no 'items' list")
    return body


def _split_token(token: str | None) -> tuple[int, datetime | None]:
    """``"<page>|<iso>"`` or a bare ``"<page>"`` -> (page, pass-start clock or None)."""
    if not token:
        return 1, None
    page_text, _, stamp = token.partition("|")
    try:
        page = int(page_text)
        started = datetime.fromisoformat(stamp) if stamp else None
    except ValueError:
        raise ResponseError("page token is not valid") from None
    if page < 1 or (started is not None and started.tzinfo is None):
        raise ResponseError("page token is not valid")
    return page, started


def _since(watermark: str, overlap: timedelta) -> str:
    """The ``updated_since`` value: the cursor minus the overlap (an unparsable cursor is sent as it
    is)."""
    try:
        return (datetime.fromisoformat(watermark) - overlap).isoformat()
    except (ValueError, OverflowError):
        return watermark


def _aware(text: str | None) -> datetime | None:
    """``text`` as an aware instant, or None (absent, not ISO, or without an offset: an operator's
    ``start_watermark`` can be any of these, and a naive value cannot be compared)."""
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


@register
class ExampleHttpLoader(Loader):
    source_system: ClassVar[str] = "example_http"
    entity: ClassVar[str] = "items"
    load_kind: ClassVar[str] = "delta"
    # bundle_key = "example" would let sibling entities of this source share one HTTP client.

    #: Subtracted ONCE from the cursor when ``updated_since`` is built (never from the stored
    #: cursor). Covers a late-committed item and an exclusive ``updated_since``. It is NOT free:
    #: every run re-reads this window and re-writes (locks) its unchanged rows, and an item in it
    #: that is rejected is rejected again on every run while the cursor stands still (it adds no row to
    #: ``rejected_row`` while the first is open, but every run counts it). A loader whose
    #: source has an inclusive ``updated_since`` and commits in order sets it to ``timedelta(0)``.
    query_overlap: ClassVar[timedelta] = QUERY_OVERLAP

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()

    def _request_parts(self) -> tuple[str, dict[str, str]]:
        """The endpoint URL and the headers. Credentials travel in a header, never in the URL (URLs
        end up in logs and error messages)."""
        url = self._settings.example_http_url
        if not url:
            raise LoaderConfigError("CEM_EXAMPLE_HTTP_URL is not set")
        parts = urlsplit(url)
        if (
            parts.username
            or parts.password
            or any(k.lower().replace("-", "_") in _SECRET_PARAMS for k, _ in parse_qsl(parts.query))
        ):
            raise LoaderConfigError(
                "CEM_EXAMPLE_HTTP_URL must not contain credentials; "
                "set the token in CEM_EXAMPLE_HTTP_TOKEN (sent as a bearer header)"
            )
        headers: dict[str, str] = {}
        token = getattr(self._settings, "example_http_token", None)
        if token is not None:
            secret = token.get_secret_value() if hasattr(token, "get_secret_value") else str(token)
            if secret:
                if parts.scheme != "https" and self._settings.environment != "dev":
                    raise LoaderConfigError(
                        "CEM_EXAMPLE_HTTP_URL must be https when a token is set "
                        "(outside CEM_ENVIRONMENT=dev)"
                    )
                headers["Authorization"] = f"Bearer {secret}"
        return url, headers

    async def fetch_page(self, ctx: FetchContext) -> Page:
        url, headers = self._request_parts()
        page_no, started = _split_token(ctx.page_token)
        params: dict[str, Any] = {"page": page_no}
        if ctx.window_from is not None and ctx.window_to is not None:
            params["updated_from"] = ctx.window_from.isoformat()
            params["updated_until"] = ctx.window_to.isoformat()
        elif ctx.watermark:
            params["updated_since"] = _since(ctx.watermark, self.query_overlap)
        # The pass-start clock: read BEFORE the pass's first request (so before any rate-limit
        # wait) and carried in the page token to every later page. An item stamped after it cannot
        # have been seen as a real change by this pass.
        pass_start = started or datetime.now(UTC)
        body = await _get_json(ctx.session, url, params, headers)

        watermark = ctx.progress_watermark
        # A live job: the overlapped query returns items older than the cursor, which must never
        # pull the cursor back below where it stands (a naive or non-ISO value: no comparison).
        live = ctx.window_from is None and ctx.window_to is None
        floor = _aware(ctx.watermark) if live else None
        records: list[SourceRecord] = []
        rejects: list[SourceReject] = []
        for item in body["items"]:
            # One bad item rejects itself, not the page: everything that can fail on a value (the
            # key, the date parse, the UTC conversion) happens inside this try.
            try:
                record = self._to_record(item)
                updated = record.source_updated_at
                instant = None
                if updated is not None and updated.tzinfo is not None:
                    try:
                        instant = updated.astimezone(UTC)
                    except OverflowError:  # 9999-12-31T23:59:59-05:00 is year 10000 in UTC
                        raise ValueError("updated_at is out of range") from None
                    if instant > pass_start:
                        instant = None  # loaded, but it must not move the cursor
                    elif floor is not None and instant < floor:
                        instant = None  # inside the overlap: the cursor does not go back
            except (ValueError, TypeError, KeyError, AttributeError, RecursionError) as exc:
                rejects.append(SourceReject(self._safe_key(item), self._reason(exc)))
                continue
            records.append(record)
            watermark = _max_instant(watermark, instant)
        # The key must be there: a truncated or error body without it is not "end of data" (a full
        # listing built from this template would read it as a mass deletion). null ends the pass;
        # anything else must be an integer past the page just read.
        if "next_page" not in body:
            raise ResponseError("response has no 'next_page' key")
        next_page = body["next_page"]
        if next_page is None:
            next_token = None
        elif isinstance(next_page, bool) or not isinstance(next_page, int) or next_page <= page_no:
            raise ResponseError("response 'next_page' is not an integer past the current page")
        else:
            next_token = f"{next_page}|{pass_start.isoformat()}"
        return Page(
            records=records,
            next_page_token=next_token,
            watermark=watermark,
            rejects=rejects,
        )

    @staticmethod
    def _safe_key(item: object) -> str | None:
        key = item.get("id") if isinstance(item, dict) else None
        if isinstance(key, str | int) and not isinstance(key, bool):
            text = str(key)
            return text if 0 < len(text) <= _MAX_KEY_LENGTH and "\x00" not in text else None
        return None

    @staticmethod
    def _reason(exc: Exception) -> str:
        """Fixed reasons only: the exception text (``fromisoformat`` quotes the value) is dropped."""
        if isinstance(exc, KeyError):
            return "item has no id"
        if isinstance(exc, AttributeError):
            return "item is not an object"
        return "item has an invalid value"

    @staticmethod
    def _to_record(item: dict[str, Any]) -> SourceRecord:
        if not isinstance(item, dict):
            raise AttributeError("item is not an object")
        if "id" not in item:
            raise KeyError("id")
        key = ExampleHttpLoader._safe_key(item)
        if key is None:  # null / bool / object / empty / overlong / NUL id: never stringified
            raise ValueError("item has an invalid id")
        payload = {k: item[k] for k in ALLOWED_FIELDS if k in item}
        if _holds_overlong(payload):
            raise ValueError("item has an integer too long to read")
        # Parsed as sent. A timestamp without an offset stays naive on purpose: the runner rejects
        # it to landing.rejected_row. A real loader that knows the source's zone converts it here.
        raw = item.get("updated_at")
        updated = datetime.fromisoformat(raw) if raw else None
        return SourceRecord(source_key=key, payload=payload, source_updated_at=updated)
