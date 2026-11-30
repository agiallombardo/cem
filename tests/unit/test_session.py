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
