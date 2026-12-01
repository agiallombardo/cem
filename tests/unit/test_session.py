import asyncio

import httpx

from cem.config import Settings
from cem.ingestion.base import Loader
from cem.ingestion.session import SessionPool, TokenBucket


def test_token_bucket_allows_a_burst_then_paces() -> None:
    b = TokenBucket(rate_per_s=2, capacity=2)
    assert b.reserve(0.0) == 0.0
    assert b.reserve(0.0) == 0.0
    assert b.reserve(0.0) == 0.5  # third request waits for half a second
    assert b.reserve(0.0) == 1.0  # the next waits behind it
    assert b.reserve(10.0) == 0.0  # refilled after a quiet spell


def test_token_bucket_zero_rate_is_unlimited() -> None:
    b = TokenBucket(rate_per_s=0)
    assert all(b.reserve(0.0) == 0.0 for _ in range(100))


async def test_acquire_sleeps_for_the_reserved_wait() -> None:
    slept: list[float] = []

    async def fake_sleep(s: float) -> None:
        slept.append(s)

    b = TokenBucket(1, capacity=1, clock=lambda: 0.0, sleep=fake_sleep)
    await b.acquire()
    await b.acquire()
    assert slept == [1.0]


def _loader(source: str, entity: str, bundle: str | None) -> type[Loader]:
    class L(Loader):
        source_system = source
        bundle_key = bundle

        async def fetch_page(self, ctx):  # type: ignore[no-untyped-def]
            raise NotImplementedError

    L.entity = entity
    return L


async def test_pool_shares_gate_per_source_and_client_per_bundle_key() -> None:
    made: list[str] = []

    def factory(cls: type[Loader], _s: Settings) -> httpx.AsyncClient:
        made.append(f"{cls.source_system}/{cls.entity}")
        return httpx.AsyncClient()

    pool = SessionPool(Settings(_env_file=None), factory)  # type: ignore[call-arg]
    a = pool.session_for(_loader("sf", "account", "crm"))
    b = pool.session_for(_loader("sf", "deal", "crm"))  # same bundle: shares the client
    c = pool.session_for(_loader("sf", "case", None))  # no bundle key: its own client
    d = pool.session_for(_loader("sn", "ticket", None))  # another system: another gate

    assert a.client is b.client and a.client is not c.client
    assert a.bucket is c.bucket is b.bucket and a.semaphore is c.semaphore  # one gate per system
    assert d.bucket is not a.bucket and d.semaphore is not a.semaphore
    assert len(made) == 3
    await pool.aclose()


async def test_concurrency_cap_limits_in_flight_requests() -> None:
    in_flight = peak = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0.01)
        in_flight -= 1
        return httpx.Response(200)

    cfg = Settings(_env_file=None, ingest_source_max_concurrency=2, ingest_source_rate_per_s=0)  # type: ignore[call-arg]
    pool = SessionPool(cfg, lambda c, s: httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    session = pool.session_for(_loader("sf", "account", None))
    await asyncio.gather(*(session.request("GET", "http://x/") for _ in range(8)))
    assert peak == 2
    await pool.aclose()


async def test_per_source_limits_override_the_global_defaults() -> None:
    cfg = Settings(  # type: ignore[call-arg]
        _env_file=None,
        ingest_source_max_concurrency=2,
        ingest_source_rate_per_s=5,
        ingest_source_limits={"sf": {"max_concurrency": 7}, "sn": {"rate_per_s": 0}},
    )
    assert cfg.source_limits("sf") == (7, 5.0)  # unset field falls back to the default
    assert cfg.source_limits("sn") == (2, 0.0)  # 0 = unlimited is a real override
    assert cfg.source_limits("other") == (2, 5.0)

    pool = SessionPool(cfg, lambda c, s: httpx.AsyncClient())
    sf = pool.session_for(_loader("sf", "account", None))
    sn = pool.session_for(_loader("sn", "ticket", None))
    assert sf.semaphore._value == 7
    assert sf.bucket.rate == 5.0 and sn.bucket.rate == 0.0
    await pool.aclose()


def test_per_source_limits_parse_from_env(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setenv(
        "CEM_INGEST_SOURCE_LIMITS", '{"sf": {"max_concurrency": 4, "rate_per_s": 10}}'
    )
    assert Settings(_env_file=None).source_limits("sf") == (4, 10.0)  # type: ignore[call-arg]


# ---- I7: a total deadline and a byte limit inside the session -------------------------------------


def _session_over(handler, **kw):  # type: ignore[no-untyped-def]
    from cem.ingestion.session import SourceSession

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return SourceSession(client, TokenBucket(0), asyncio.Semaphore(1), **kw)


async def test_a_slow_exchange_hits_the_total_deadline_while_holding_the_permit() -> None:
    import pytest

    from cem.ingestion.session import ResponseError

    async def slow(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5)
        return httpx.Response(200, content=b"{}")

    session = _session_over(slow, total_timeout_s=0.05)
    with pytest.raises(ResponseError, match="time limit"):
        await session.request("GET", "https://s.test/x")
    with pytest.raises(ResponseError, match="time limit"):
        await session.read_bounded("GET", "https://s.test/x", max_bytes=100)
    assert not session.semaphore.locked()  # the permit came back


async def test_the_deadline_does_not_count_the_wait_for_the_permit() -> None:
    session = _session_over(lambda r: httpx.Response(200, content=b"ok"), total_timeout_s=0.2)
    await session.semaphore.acquire()
    waiter = asyncio.ensure_future(session.request("GET", "https://s.test/x"))
    await asyncio.sleep(0.4)  # waits longer than the deadline for the permit
    session.semaphore.release()
    assert (await waiter).content == b"ok"


async def test_request_keeps_its_return_contract_and_gains_a_byte_limit() -> None:
    import pytest

    from cem.ingestion.session import ResponseError

    session = _session_over(lambda r: httpx.Response(404, content=b"x" * 50, headers={"x-k": "v"}))
    plain = await session.request("GET", "https://s.test/x")
    assert plain.status_code == 404 and plain.content == b"x" * 50  # no raise_for_status

    limited = await session.request("GET", "https://s.test/x", max_bytes=100)
    assert limited.status_code == 404 and limited.content == b"x" * 50
    assert limited.headers["x-k"] == "v" and limited.text == "x" * 50

    with pytest.raises(ResponseError, match="larger than 10 bytes"):
        await session.request("GET", "https://s.test/x", max_bytes=10)
    declared = _session_over(
        lambda r: httpx.Response(200, content=b"", headers={"content-length": "999"})
    )
    with pytest.raises(ResponseError, match="larger than 10 bytes"):
        await declared.read_bounded("GET", "https://s.test/x", max_bytes=10)


async def test_read_bounded_raises_for_status_before_reading() -> None:
    import pytest

    session = _session_over(lambda r: httpx.Response(500, content=b"x"))
    with pytest.raises(httpx.HTTPStatusError):
        await session.read_bounded("GET", "https://s.test/x", max_bytes=100)


async def test_the_pool_passes_the_configured_total_deadline() -> None:
    pool = SessionPool(
        Settings(_env_file=None, ingest_http_total_timeout_s=77),  # type: ignore[call-arg]
        lambda cls, s: httpx.AsyncClient(),
    )
    session = pool.session_for(_loader("sf", "account", None))
    assert session.total_timeout_s == 77
    await pool.aclose()


async def test_a_head_204_or_304_declared_length_is_not_refused_and_huge_ones_are() -> None:
    import pytest

    from cem.ingestion.session import ResponseError

    head = _session_over(
        lambda r: httpx.Response(200, content=b"", headers={"content-length": "999999"})
    )
    assert (await head.request("HEAD", "https://s.test/x", max_bytes=10)).status_code == 200
    for status in (204, 304):
        quiet = _session_over(
            lambda r, status=status: httpx.Response(status, headers={"content-length": "999999"})
        )
        assert (await quiet.request("GET", "https://s.test/x", max_bytes=10)).status_code == status
    huge = _session_over(
        lambda r: httpx.Response(200, content=b"", headers={"content-length": "9" * 5000})
    )
    with pytest.raises(ResponseError, match="larger than 10 bytes"):
        await huge.read_bounded("GET", "https://s.test/x", max_bytes=10)
