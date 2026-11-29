"""TEMPLATE loader: pulls pages of JSON from an HTTP endpoint. Copy it for a real source.

This is not a real source. ``source_system`` 'example_http' must exist in ``core.source_system``
and a ``landing.feed`` row must register ('example_http', 'items') before it can run.

Contract with the (imaginary) endpoint, ``GET <CEM_EXAMPLE_HTTP_URL>?page=N`` plus optional
``updated_since=<iso>`` (live jobs) or ``updated_from`` / ``updated_until`` (backfill chunk)::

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
(it lands in ``rejected_row``); it never fails the page.

A loader is STATELESS between pages: the page number is the ``page_token`` and the cursor reached
is returned in ``Page.watermark``, so a crashed job resumes at the last committed page.

PII / content rule (spec section 11): strip content and personal data BEFORE returning records.
Do it with an allow-list (``ALLOWED_FIELDS``), never a deny-list: a new field upstream must not
start flowing into CEM by accident. Review the list per source.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any, ClassVar
from urllib.parse import parse_qsl, urlsplit

from cem.config import Settings, get_settings
from cem.ingestion.base import FetchContext, Loader, Page, SourceRecord, SourceReject
from cem.ingestion.registry import register
from cem.ingestion.session import SourceSession

#: Only these fields reach CEM. Everything else (notes, descriptions, people) is dropped here.
ALLOWED_FIELDS = ("name", "status", "updated_at")

#: A response bigger than this fails the page (streamed with a byte limit, not read whole first).
MAX_RESPONSE_BYTES = 20 * 1024 * 1024

#: Query parameters that look like credentials; the URL setting must not carry any.
_SECRET_PARAMS = frozenset(
    {"api_key", "apikey", "key", "token", "access_token", "auth", "password", "secret", "sig"}
)


class LoaderConfigError(RuntimeError):
    safe_to_store = True  # our own message, no source values


class ResponseError(RuntimeError):
    """The endpoint answered with something this loader cannot use (size, JSON, shape)."""

    safe_to_store = True  # messages name limits and shapes, never content


def _max_instant(current: str | None, candidate: datetime | None) -> str | None:
    if candidate is None:
        return current
    if current is None or datetime.fromisoformat(current) < candidate:
        return candidate.isoformat()
    return current


async def _get_json(
    session: SourceSession, url: str, params: dict[str, Any], headers: dict[str, str]
) -> dict[str, Any]:
    """GET under the session's concurrency cap and rate limit, reading at most MAX_RESPONSE_BYTES."""
    async with session.semaphore:
        await session.bucket.acquire()
        async with session.client.stream("GET", url, params=params, headers=headers) as response:
            response.raise_for_status()
            declared = response.headers.get("content-length")
            if declared and declared.isdigit() and int(declared) > MAX_RESPONSE_BYTES:
                raise ResponseError(f"response is larger than {MAX_RESPONSE_BYTES} bytes")
            chunks: list[bytes] = []
            size = 0
            async for chunk in response.aiter_bytes():
                size += len(chunk)
                if size > MAX_RESPONSE_BYTES:
                    raise ResponseError(f"response is larger than {MAX_RESPONSE_BYTES} bytes")
                chunks.append(chunk)
    try:
        body = json.loads(b"".join(chunks))
    except ValueError:
        raise ResponseError("response is not valid JSON") from None
    if not isinstance(body, dict) or not isinstance(body.get("items"), list):
        raise ResponseError("response has no 'items' list")
    return body


@register
class ExampleHttpLoader(Loader):
    source_system: ClassVar[str] = "example_http"
    entity: ClassVar[str] = "items"
    load_kind: ClassVar[str] = "delta"
    # bundle_key = "example" would let sibling entities of this source share one HTTP client.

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
            or any(k.lower() in _SECRET_PARAMS for k, _ in parse_qsl(parts.query))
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
                headers["Authorization"] = f"Bearer {secret}"
        return url, headers

    async def fetch_page(self, ctx: FetchContext) -> Page:
        url, headers = self._request_parts()
        params: dict[str, Any] = {"page": int(ctx.page_token or 1)}
        if ctx.window_from is not None and ctx.window_to is not None:
            params["updated_from"] = ctx.window_from.isoformat()
            params["updated_until"] = ctx.window_to.isoformat()
        elif ctx.watermark:
            params["updated_since"] = ctx.watermark
        body = await _get_json(ctx.session, url, params, headers)

        watermark = ctx.progress_watermark
        records: list[SourceRecord] = []
        rejects: list[SourceReject] = []
        for item in body["items"]:
            # One bad item rejects itself, not the page.
            try:
                record = self._to_record(item)
            except (ValueError, TypeError, KeyError, AttributeError) as exc:
                rejects.append(SourceReject(self._safe_key(item), self._reason(exc)))
                continue
            records.append(record)
            updated = record.source_updated_at
            if updated is not None and updated.tzinfo is not None:
                watermark = _max_instant(watermark, updated.astimezone(UTC))
        next_page = body.get("next_page")
        return Page(
            records=records,
            next_page_token=None if next_page is None else str(next_page),
            watermark=watermark,
            rejects=rejects,
        )

    @staticmethod
    def _safe_key(item: object) -> str | None:
        key = item.get("id") if isinstance(item, dict) else None
        if isinstance(key, str | int) and not isinstance(key, bool):
            text = str(key)
            return text if 0 < len(text) <= 512 and "\x00" not in text else None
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
        payload = {k: item[k] for k in ALLOWED_FIELDS if k in item}
        # Parsed as sent. A timestamp without an offset stays naive on purpose: the runner rejects
        # it to landing.rejected_row. A real loader that knows the source's zone converts it here.
        raw = item.get("updated_at")
        updated = datetime.fromisoformat(raw) if raw else None
        return SourceRecord(source_key=str(item["id"]), payload=payload, source_updated_at=updated)
