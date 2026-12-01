import asyncio
import json
from datetime import UTC, datetime, timedelta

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
    assert p1.next_page_token is not None and p1.next_page_token.startswith("2|")
    assert [r.source_key for r in p1.records] == ["A-1"]
    assert p1.records[0].payload == {
        "name": "One", "status": "open", "updated_at": "2026-11-27T10:00:00Z",
    }  # fmt: skip
    blob = json.dumps([r.payload for r in p1.records])
    assert "notes" not in blob and "contact_email" not in blob
    # one fixed overlap is subtracted at query time (QUERY_OVERLAP); the stored cursor stays exact
    assert seen[0].url.params["updated_since"] == "2026-10-31T23:55:00+00:00"
    assert p1.watermark == datetime(2026, 11, 27, 10, tzinfo=UTC).isoformat()

    # page 2 is fetched statelessly from the token and the committed progress watermark
    p2 = await loader.fetch_page(
        _ctx(session, page_token=p1.next_page_token, progress_watermark=p1.watermark)
    )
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
    assert q["updated_since"] == "2026-10-31T23:55:00+00:00"
    assert len(q.multi_items()) == 3


# ---- I1/I2: pass-start clock in the token, one overlap at query time ---------------------------------


async def test_the_pass_start_clock_travels_in_the_page_token_and_caps_the_cursor() -> None:
    """Page 2 runs later than page 1; an item stamped between them must not move the cursor."""
    loader = ExampleHttpLoader(_settings())
    t0 = datetime.now(UTC)
    page1_items = [{"id": "a", "updated_at": (t0 - timedelta(hours=1)).isoformat()}]
    p1 = await loader.fetch_page(_ctx(_session({1: {"items": page1_items, "next_page": 2}}, [])))
    page_str, _, iso = (p1.next_page_token or "").partition("|")
    assert page_str == "2"
    stamp = datetime.fromisoformat(iso)
    assert t0 <= stamp <= datetime.now(UTC)  # the clock taken before page 1's request

    # k3 changed AFTER the pass started (a pause between pages): it loads, but is ignored for the
    # cursor, so the next run still asks from before it.
    late = [{"id": "k3", "updated_at": (stamp + timedelta(seconds=30)).isoformat()}]
    p2 = await loader.fetch_page(
        _ctx(
            _session({2: {"items": late, "next_page": None}}, []),
            page_token=p1.next_page_token,
            progress_watermark=p1.watermark,
        )
    )
    assert [r.source_key for r in p2.records] == ["k3"]
    assert p2.watermark == p1.watermark  # unchanged: the late instant was ignored
    # the clock is NOT re-read on page 2: the same stamp is what bounds it (token is final)
    assert p2.next_page_token is None


async def test_a_bare_page_token_is_still_accepted() -> None:
    p = await ExampleHttpLoader(_settings()).fetch_page(
        _ctx(_session({3: {"items": [], "next_page": 4}}, []), page_token="3")
    )
    assert p.next_page_token is not None and p.next_page_token.startswith("4|")


async def test_one_overlap_is_subtracted_at_query_time_and_the_cursor_stays_exact() -> None:
    from cem.ingestion.sources.example_http import QUERY_OVERLAP

    seen: list[httpx.Request] = []
    wm = "2026-11-01T12:00:00+00:00"
    items = [{"id": "a", "updated_at": "2026-11-01T12:00:00Z"}]
    page = await ExampleHttpLoader(_settings()).fetch_page(
        _ctx(_session(_one_page(items), seen), watermark=wm, progress_watermark=wm)
    )
    sent = datetime.fromisoformat(seen[0].url.params["updated_since"])
    assert sent == datetime(2026, 11, 1, 12, tzinfo=UTC) - QUERY_OVERLAP
    assert page.watermark == wm  # a true high-water mark, not the overlapped value


async def test_an_item_stamped_just_before_the_cursor_is_asked_for() -> None:
    """The late-committed item (2 s older than the cursor) is inside the query window."""
    from cem.ingestion.sources.example_http import QUERY_OVERLAP

    assert QUERY_OVERLAP.total_seconds() >= 60
    seen: list[httpx.Request] = []
    wm = datetime(2026, 11, 1, 12, tzinfo=UTC)
    await ExampleHttpLoader(_settings()).fetch_page(
        _ctx(_session(_one_page([]), seen), watermark=wm.isoformat())
    )
    since = datetime.fromisoformat(seen[0].url.params["updated_since"])
    assert since < wm - timedelta(seconds=2)


# ---- I3: next_page must be present, null, or a greater int --------------------------------------------


@pytest.mark.parametrize(
    "body",
    [
        {"items": []},  # key absent: truncated or error body, not "end of data"
        {"items": [], "error": "rate_limited"},
        {"items": [], "next_page": False},
        {"items": [], "next_page": True},
        {"items": [], "next_page": "2"},
        {"items": [], "next_page": 2.0},
        {"items": [], "next_page": 1},  # not greater than the current page
        {"items": [], "next_page": 0},
        {"items": [], "next_page": -3},
        {"items": [], "next_page": [2]},
    ],
)
async def test_a_bad_next_page_is_a_response_error(body: dict) -> None:
    from cem.ingestion.sources.example_http import ResponseError

    with pytest.raises(ResponseError, match="next_page"):
        await ExampleHttpLoader(_settings()).fetch_page(_ctx(_session({1: body}, [])))


async def test_a_null_next_page_ends_the_pass() -> None:
    page = await ExampleHttpLoader(_settings()).fetch_page(
        _ctx(_session({1: {"items": [], "next_page": None}}, []))
    )
    assert page.next_page_token is None


# ---- I7: the loader uses the session's bounded read -------------------------------------------------


async def test_the_template_reads_through_the_session(monkeypatch: pytest.MonkeyPatch) -> None:
    session = _session(_one_page([]), [])
    calls: list[int] = []
    original = session.read_bounded

    async def spy(method, url, *, max_bytes, **kw):  # type: ignore[no-untyped-def]
        calls.append(max_bytes)
        return await original(method, url, max_bytes=max_bytes, **kw)

    monkeypatch.setattr(
        type(session), "read_bounded", lambda self, *a, **k: spy(*a, **k), raising=False
    )
    await ExampleHttpLoader(_settings()).fetch_page(_ctx(session))
    from cem.ingestion.sources.example_http import MAX_RESPONSE_BYTES

    assert calls == [MAX_RESPONSE_BYTES]


# ---- M2: a token never travels over plain http outside dev ------------------------------------------


async def test_a_token_over_plain_http_is_refused_outside_dev() -> None:
    from pydantic import SecretStr

    for env, allowed in (("prod", False), ("dev", True)):
        settings = Settings(  # type: ignore[call-arg]
            _env_file=None,
            environment=env,
            example_http_url="http://s.example/items",
            example_http_token=SecretStr("tok-123"),
            **(
                {}
                if env == "dev"
                else {
                    "database_url": "postgresql+psycopg://u:p@db.example.com/d?sslmode=verify-full&sslrootcert=system",
                    "api_keys": "dash:aaaaaaaaaaaaaaaa",
                }
            ),
        )
        seen: list[httpx.Request] = []
        loader = ExampleHttpLoader(settings)
        if allowed:
            await loader.fetch_page(_ctx(_session(_one_page([]), seen)))
            assert seen[0].headers["authorization"] == "Bearer tok-123"
        else:
            with pytest.raises(LoaderConfigError, match="https"):
                await loader.fetch_page(_ctx(_session(_one_page([]), seen)))
            assert seen == []  # nothing was sent


# ---- M4: an overlong integer rejects the item, not the page ------------------------------------------


async def test_an_overlong_integer_rejects_its_item_not_the_page() -> None:
    huge = "9" * 6000
    body = (
        '{"items": [{"id": 1, "name": "ok"}, {"id": ' + huge + "}, "
        '{"id": 3, "name": ' + huge + '}, {"id": 4, "name": [' + huge + "]}, "
        '{"id": 5, "notes": ' + huge + '}], "next_page": null}'
    )
    page = await ExampleHttpLoader(_settings()).fetch_page(_ctx(_big_session(body.encode())))
    assert [r.source_key for r in page.records] == ["1", "5"]  # a dropped field is not stored
    assert [(r.source_key, r.reason) for r in page.rejects] == [
        (None, "item has an invalid value"),
        ("3", "item has an invalid value"),
        ("4", "item has an invalid value"),
    ]


# ---- review round: deep nesting, the cursor floor, the overlap switch --------------------------------


def _nested(depth: int) -> list:
    value: list = []
    for _ in range(depth):
        value = [value]
    return value


async def test_a_deeply_nested_item_does_not_fail_the_page() -> None:
    items = [{"id": "ok", "name": "x"}, {"id": "bad", "name": _nested(900)}]
    page = await ExampleHttpLoader(_settings()).fetch_page(_ctx(_session(_one_page(items), [])))
    # the walk is iterative: nesting is the runner's to judge (canonical_json), not a page failure
    assert [r.source_key for r in page.records] == ["ok", "bad"] and page.rejects == []


async def test_json_nested_beyond_the_parser_is_a_response_error() -> None:
    from cem.ingestion.session import ResponseError

    body = b'{"items":' + b"[" * 200_000 + b"]" * 200_000 + b',"next_page":null}'
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, content=body))
    )
    session = SourceSession(client, TokenBucket(0), asyncio.Semaphore(2))
    with pytest.raises(ResponseError):
        await ExampleHttpLoader(_settings()).fetch_page(_ctx(session))


async def test_an_item_inside_the_overlap_never_pulls_the_cursor_back() -> None:
    wm = "2026-11-01T12:00:00+00:00"
    items = [{"id": "old", "updated_at": "2026-11-01T11:57:00+00:00"}]
    page = await ExampleHttpLoader(_settings()).fetch_page(
        _ctx(_session(_one_page(items), []), watermark=wm)
    )
    assert [r.source_key for r in page.records] == ["old"]  # still loaded
    assert page.watermark is None  # the runner keeps the cursor it has


@pytest.mark.parametrize("operator_value", ["2026-11-01T12:00:00", "yesterday"])
async def test_a_naive_or_non_iso_start_watermark_is_not_compared(operator_value: str) -> None:
    items = [{"id": "a", "updated_at": "2026-11-01T11:57:00+00:00"}]
    page = await ExampleHttpLoader(_settings()).fetch_page(
        _ctx(_session(_one_page(items), []), watermark=operator_value)
    )
    assert page.watermark == "2026-11-01T11:57:00+00:00"


async def test_a_loader_can_switch_the_overlap_off() -> None:
    class Exact(ExampleHttpLoader):
        query_overlap = timedelta(0)

    seen: list[httpx.Request] = []
    await Exact(_settings()).fetch_page(
        _ctx(_session(_one_page([]), seen), watermark="2026-11-01T00:00:00+00:00")
    )
    assert seen[0].url.params["updated_since"] == "2026-11-01T00:00:00+00:00"
