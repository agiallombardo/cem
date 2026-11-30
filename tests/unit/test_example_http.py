import asyncio
import json
from datetime import UTC, datetime

import httpx
import pytest

from cem.config import Settings
from cem.ingestion.base import FetchContext
from cem.ingestion.session import SourceSession, TokenBucket
from cem.ingestion.sources.example_http import ExampleHttpLoader, LoaderConfigError


def _settings(url: str | None = "https://source.test/items") -> Settings:
    return Settings(_env_file=None, example_http_url=url)  # type: ignore[call-arg]


def _session(pages: dict[int, dict], seen: list[httpx.Request]) -> SourceSession:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=pages[int(request.url.params["page"])])

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return SourceSession(client, TokenBucket(0), asyncio.Semaphore(2))


def _ctx(session: SourceSession, **kw) -> FetchContext:
    base = dict(
        watermark=None, progress_watermark=None, page_token=None, window_from=None,
        window_to=None, job_kind="scheduled", session=session,
    )  # fmt: skip
    base.update(kw)
    return FetchContext(**base)


PAGES = {
    1: {
        "items": [
            {
                "id": "A-1",
                "name": "One",
                "status": "open",
                "updated_at": "2026-11-27T10:00:00Z",
                "notes": "customer SSN 123",
                "contact_email": "x@y.z",
            },
        ],
        "next_page": 2,
    },
    2: {
        "items": [{"id": 2, "name": "Two", "updated_at": "2026-11-27T12:30:00+02:00"}],
        "next_page": None,
    },
}


async def test_pages_use_the_token_strip_pii_and_report_the_watermark() -> None:
    seen: list[httpx.Request] = []
    loader = ExampleHttpLoader(_settings())
    session = _session(PAGES, seen)

    p1 = await loader.fetch_page(_ctx(session, watermark="2026-11-01T00:00:00+00:00"))
    assert p1.next_page_token == "2"
    assert [r.source_key for r in p1.records] == ["A-1"]
    assert p1.records[0].payload == {
        "name": "One", "status": "open", "updated_at": "2026-11-27T10:00:00Z",
    }  # fmt: skip
    blob = json.dumps([r.payload for r in p1.records])
    assert "notes" not in blob and "contact_email" not in blob
    assert seen[0].url.params["updated_since"] == "2026-11-01T00:00:00+00:00"
    assert p1.watermark == datetime(2026, 11, 27, 10, tzinfo=UTC).isoformat()

    # page 2 is fetched statelessly from the token and the committed progress watermark
    p2 = await loader.fetch_page(_ctx(session, page_token="2", progress_watermark=p1.watermark))
    assert p2.next_page_token is None
    assert seen[1].url.params["page"] == "2"
    assert (
        p2.watermark == datetime(2026, 11, 27, 10, 30, tzinfo=UTC).isoformat()
    )  # 12:30+02:00 is later


async def test_backfill_chunk_sends_the_window() -> None:
    seen: list[httpx.Request] = []
    session = _session({1: {"items": [], "next_page": None}}, seen)
    a = datetime(2026, 1, 1, tzinfo=UTC)
    b = datetime(2026, 1, 2, tzinfo=UTC)
    await ExampleHttpLoader(_settings()).fetch_page(
        _ctx(session, window_from=a, window_to=b, job_kind="backfill")
    )
    assert seen[0].url.params["updated_from"] == a.isoformat()
    assert seen[0].url.params["updated_until"] == b.isoformat()
    assert "updated_since" not in seen[0].url.params


async def test_naive_timestamp_stays_naive_for_the_runner_to_reject() -> None:
    pages = {1: {"items": [{"id": "n", "updated_at": "2026-11-27T10:00:00"}], "next_page": None}}
    page = await ExampleHttpLoader(_settings()).fetch_page(_ctx(_session(pages, [])))
    rec = page.records[0]
    assert rec.source_updated_at is not None and rec.source_updated_at.tzinfo is None
    assert page.watermark is None  # nothing trustworthy seen


async def test_watermark_unchanged_when_nothing_new() -> None:
    session = _session({1: {"items": [], "next_page": None}}, [])
    page = await ExampleHttpLoader(_settings()).fetch_page(_ctx(session, progress_watermark="w1"))
    assert page.records == [] and page.watermark == "w1"


async def test_http_error_propagates() -> None:
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    session = SourceSession(client, TokenBucket(0), asyncio.Semaphore(1))
    with pytest.raises(httpx.HTTPStatusError):
        await ExampleHttpLoader(_settings()).fetch_page(_ctx(session))


async def test_missing_url_is_a_config_error() -> None:
    with pytest.raises(LoaderConfigError):
        await ExampleHttpLoader(_settings(url=None)).fetch_page(_ctx(_session(PAGES, [])))


# ---- wave 4: per-record guard, size cap, credentials ------------------------------------------------


async def test_one_bad_item_rejects_itself_not_the_page() -> None:
    pages = {
        1: {
            "items": [
                {"id": "ok", "name": "fine", "updated_at": "2026-11-27T10:00:00Z"},
                {"id": "bad-date", "updated_at": "SECRET-not-a-date"},
                {"id": "bad-type", "updated_at": 12345},
                {"name": "no id"},
                "not an object",
                {"id": "ok2", "name": "fine too"},
            ],
            "next_page": None,
        }
    }
    page = await ExampleHttpLoader(_settings()).fetch_page(_ctx(_session(pages, [])))

    assert [r.source_key for r in page.records] == ["ok", "ok2"]
    assert [(r.source_key, r.reason) for r in page.rejects] == [
        ("bad-date", "item has an invalid value"),
        ("bad-type", "item has an invalid value"),
        (None, "item has no id"),
        (None, "item is not an object"),
    ]
    assert "SECRET" not in repr(page.rejects)  # the exception text quotes the value; never kept
    assert page.watermark == datetime(2026, 11, 27, 10, tzinfo=UTC).isoformat()


def _big_session(body: bytes, headers: dict[str, str] | None = None) -> SourceSession:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body, headers=headers)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return SourceSession(client, TokenBucket(0), asyncio.Semaphore(1))


async def test_response_over_the_byte_limit_fails_clearly(monkeypatch: pytest.MonkeyPatch) -> None:
    from cem.ingestion.sources import example_http

    monkeypatch.setattr(example_http, "MAX_RESPONSE_BYTES", 1000)
    body = json.dumps({"items": [{"id": str(i)} for i in range(500)], "next_page": None}).encode()
    assert len(body) > 1000
    with pytest.raises(example_http.ResponseError, match="larger than 1000 bytes"):
        await ExampleHttpLoader(_settings()).fetch_page(_ctx(_big_session(body)))
    # a declared Content-Length is refused before the body is read
    with pytest.raises(example_http.ResponseError, match="larger than"):
        await ExampleHttpLoader(_settings()).fetch_page(
            _ctx(_big_session(b"{}", {"content-length": "999999"}))
        )


async def test_garbage_and_wrong_shape_are_clear_errors() -> None:
    from cem.ingestion.sources.example_http import ResponseError

    for body in (b"<html>", b"[]", b'{"items": 3}'):
        with pytest.raises(ResponseError):
            await ExampleHttpLoader(_settings()).fetch_page(_ctx(_big_session(body)))


@pytest.mark.parametrize(
    "url",
    [
        "https://user:pass@source.test/items",
        "https://source.test/items?api_key=SECRET",
        "https://source.test/items?x=1&Token=SECRET",
        "https://source.test/items?code=SECRET",
        "https://source.test/items?client_secret=SECRET",
        "https://source.test/items?Signature=SECRET",
        "https://source.test/items?subscription-key=SECRET",
        "https://source.test/items?X-Api-Key=SECRET",
        "https://source.test/items?x_api_key=SECRET",
        "https://source.test/items?subscription_key=SECRET",
    ],
)
async def test_credentials_in_the_url_are_refused(url: str) -> None:
    with pytest.raises(LoaderConfigError, match="credentials") as err:
        await ExampleHttpLoader(_settings(url)).fetch_page(_ctx(_session(PAGES, [])))
    assert "SECRET" not in str(err.value) and "pass" not in str(err.value)


async def test_the_token_goes_in_a_header_never_in_the_url() -> None:
    from pydantic import SecretStr

    settings = _settings()
    object.__setattr__(settings, "example_http_token", SecretStr("tok-123"))
    seen: list[httpx.Request] = []
    await ExampleHttpLoader(settings).fetch_page(_ctx(_session(PAGES, seen)))
    assert seen[0].headers["authorization"] == "Bearer tok-123"
    assert "tok-123" not in str(seen[0].url)


# ---- keys, dates and the configured query string (G13, G14, G15) -------------------------------


def _one_page(items: list) -> dict[int, dict]:
    return {1: {"items": items, "next_page": None}}


@pytest.mark.parametrize(
    "bad_id", [None, True, False, {"x": "SECRET-CONTENT"}, [1], 1.5, "", "a\x00b", "k" * 513]
)
async def test_an_unsafe_id_is_rejected_never_stringified(bad_id: object) -> None:
    loader = ExampleHttpLoader(_settings())
    items = [{"id": bad_id, "name": "bad"}, {"id": 7, "name": "ok"}, {"id": "A"}]
    page = await loader.fetch_page(_ctx(_session(_one_page(items), [])))
    assert [r.source_key for r in page.records] == ["7", "A"]
    assert len(page.rejects) == 1
    assert "SECRET-CONTENT" not in repr(page.rejects)
    assert page.rejects[0].source_key is None


async def test_an_overflowing_updated_at_rejects_the_item_not_the_page() -> None:
    loader = ExampleHttpLoader(_settings())
    items = [
        {"id": "late", "updated_at": "9999-12-31T23:59:59-05:00"},
        {"id": "ok", "updated_at": "2026-11-27T10:00:00Z"},
    ]
    page = await loader.fetch_page(_ctx(_session(_one_page(items), [])))
    assert [r.source_key for r in page.records] == ["ok"]
    assert [r.source_key for r in page.rejects] == ["late"]
    assert page.watermark == datetime(2026, 11, 27, 10, tzinfo=UTC).isoformat()


async def test_a_far_future_item_does_not_push_the_watermark_past_fetch_time() -> None:
    loader = ExampleHttpLoader(_settings())
    items = [{"id": "f", "updated_at": "2099-01-01T00:00:00Z"}]
    page = await loader.fetch_page(_ctx(_session(_one_page(items), [])))
    assert [r.source_key for r in page.records] == ["f"]  # still loaded
    assert page.watermark is None  # and the cursor did not move
    page = await loader.fetch_page(
        _ctx(
            _session(_one_page(items), []),
            watermark="2026-11-01T00:00:00+00:00",
            progress_watermark="2026-11-01T00:00:00+00:00",
        )
    )
    assert [r.source_key for r in page.records] == ["f"]
    assert page.watermark == "2026-11-01T00:00:00+00:00"


async def test_a_page_mixing_a_normal_and_a_far_future_item_keeps_the_normal_watermark() -> None:
    items = [
        {"id": "far", "updated_at": "2099-01-01T00:00:00Z"},
        {"id": "ok", "updated_at": "2026-11-27T10:00:00Z"},
    ]
    page = await ExampleHttpLoader(_settings()).fetch_page(_ctx(_session(_one_page(items), [])))
    assert [r.source_key for r in page.records] == ["far", "ok"]
    assert page.watermark == datetime(2026, 11, 27, 10, tzinfo=UTC).isoformat()


async def test_after_a_far_future_item_the_next_run_asks_from_the_same_point() -> None:
    """A change stamped in the minutes after run 1 is still fetched by run 2."""
    loader = ExampleHttpLoader(_settings())
    far = [{"id": "far", "updated_at": "2099-01-01T00:00:00Z"}]
    seen1: list[httpx.Request] = []
    first = await loader.fetch_page(
        _ctx(_session(_one_page(far), seen1), watermark="2026-11-01T00:00:00+00:00")
    )
    seen2: list[httpx.Request] = []
    changed = [{"id": "c", "updated_at": datetime.now(UTC).isoformat()}]
    second = await loader.fetch_page(
        _ctx(
            _session(_one_page(changed), seen2),
            watermark=first.watermark or "2026-11-01T00:00:00+00:00",
        )
    )
    assert first.watermark is None  # the runner keeps the job's old watermark
    assert seen2[0].url.params["updated_since"] == seen1[0].url.params["updated_since"]
    assert [r.source_key for r in second.records] == ["c"]


async def test_the_configured_query_string_is_kept_and_merged() -> None:
    seen: list[httpx.Request] = []
    loader = ExampleHttpLoader(_settings("https://source.test/items?tenant=1&page=99"))
    await loader.fetch_page(
        _ctx(_session(_one_page([]), seen), watermark="2026-11-01T00:00:00+00:00")
    )
    q = seen[0].url.params
    assert q["tenant"] == "1"
    assert q["page"] == "1"  # the loader's own parameter wins on a clash
    assert q["updated_since"] == "2026-11-01T00:00:00+00:00"
    assert len(q.multi_items()) == 3
