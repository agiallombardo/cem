"""Every write route answers from the transaction that made the change (one transaction per call).

A second, separate read after the commit could fail for work that had succeeded (503 for a started
job); with the read inside the transaction, a failing read rolls the change back instead."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from cem.api.deps import ReadConn, get_engine
from cem.api.v1 import feeds as feed_routes
from cem.api.v1 import ingest as ingest_routes
from cem.config import Settings
from cem.db.transaction import transaction
from cem.ingestion import registry
from cem.main import create_app
from tests.conftest import APP_KEY, auth
from tests.integration.conftest import Feed, ScriptedLoader, register_feed

pytestmark = pytest.mark.integration

JOBS = "/api/v1/ingest/jobs"


class CountingEngine:
    """Counts the transactions a request opens (``transaction()`` calls ``begin()``)."""

    def __init__(self, inner: AsyncEngine) -> None:
        self.inner = inner
        self.begins = 0

    def begin(self) -> Any:
        self.begins += 1
        return self.inner.begin()

    def connect(self) -> Any:
        return self.inner.connect()


@pytest.fixture(autouse=True)
def _clean_registry() -> Iterator[None]:
    before = dict(registry._REGISTRY)
    yield
    registry._REGISTRY.clear()
    registry._REGISTRY.update(before)


@pytest.fixture
async def api(engine: AsyncEngine) -> AsyncIterator[tuple[httpx.AsyncClient, CountingEngine]]:
    counting = CountingEngine(engine)
    app: FastAPI = create_app(
        Settings(_env_file=None, api_keys=f"dashboards:operate:{APP_KEY}"),  # type: ignore[call-arg]
        configure_logs=False,
    )
    app.dependency_overrides[get_engine] = lambda: counting
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client, counting


def _body(feed: Feed, **extra: object) -> dict[str, object]:
    cls = type("L", (ScriptedLoader,), {"source_system": feed.code, "entity": feed.entity})
    registry._REGISTRY[(feed.code, feed.entity)] = cls
    return {"kind": "manual", "source_system": feed.code, "entity": feed.entity, **extra}


H = auth(actor="jane")


async def _job_count(engine: AsyncEngine, feed: Feed) -> int:
    async with transaction(engine, "test") as conn:
        return int(
            (
                await conn.execute(
                    text(
                        "SELECT count(*) FROM landing.ingest_job "
                        "WHERE source_system_id = :s AND entity = :e"
                    ),
                    {"s": feed.source_system_id, "e": feed.entity},
                )
            ).scalar_one()
        )


async def test_every_write_route_opens_exactly_one_transaction(
    engine: AsyncEngine, api: tuple[httpx.AsyncClient, CountingEngine]
) -> None:
    client, counting = api
    feed = await register_feed(engine)

    async def one(method: str, path: str, **kw: Any) -> httpx.Response:
        before = counting.begins
        r = await client.request(method, path, headers=H, **kw)
        assert counting.begins - before == 1, (path, counting.begins - before)
        return r

    r = await one("POST", JOBS, json=_body(feed))
    assert r.status_code == 201 and r.json()["created"] is True
    job_id = r.json()["job"]["job_id"]
    assert r.headers["Location"].endswith(f"/jobs/{job_id}")
    r = await one("POST", JOBS, json=_body(feed))  # coalesced: 200
    assert r.status_code == 200 and r.json()["coalesced"] is True
    r = await one("POST", f"{JOBS}/{job_id}/pause")
    assert r.status_code == 200 and r.json()["status"] == "paused"
    r = await one("POST", f"{JOBS}/{job_id}/resume")
    assert r.status_code == 200 and r.json()["status"] == "queued"
    r = await one("POST", f"{JOBS}/{job_id}/cancel")
    assert r.status_code == 200 and r.json()["status"] == "cancelled"
    until = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    r = await one("POST", f"/api/v1/feeds/{feed.code}/{feed.entity}/pause", json={"until": until})
    assert r.status_code == 200 and r.json()["paused_until"] is not None
    r = await one("POST", f"/api/v1/feeds/{feed.code}/{feed.entity}/resume")
    assert r.status_code == 200 and r.json()["paused_until"] is None


async def test_a_failing_readback_does_not_leave_a_started_job_behind(
    engine: AsyncEngine,
    api: tuple[httpx.AsyncClient, CountingEngine],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _ = api
    feed = await register_feed(engine)

    async def boom(*a: object, **k: object) -> None:
        raise OperationalError("SELECT", {}, Exception("connection lost"))

    monkeypatch.setattr(ingest_routes.repo, "get_job", boom)
    r = await client.post(JOBS, json=_body(feed), headers=H)
    assert r.status_code == 503 and r.json()["error"]["code"] == "database_unavailable"
    assert await _job_count(engine, feed) == 0  # the 503 is true: nothing was started


async def test_a_failing_readback_leaves_a_control_call_undone(
    engine: AsyncEngine,
    api: tuple[httpx.AsyncClient, CountingEngine],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _ = api
    feed = await register_feed(engine)
    job_id = (await client.post(JOBS, json=_body(feed), headers=H)).json()["job"]["job_id"]

    async def boom(*a: object, **k: object) -> None:
        raise OperationalError("SELECT", {}, Exception("connection lost"))

    monkeypatch.setattr(ingest_routes.repo, "get_job", boom)
    assert (await client.post(f"{JOBS}/{job_id}/pause", headers=H)).status_code == 503
    monkeypatch.undo()
    r = await client.get(f"{JOBS}/{job_id}", headers=auth())
    assert r.json()["status"] == "queued"  # still queued: the retry is safe


async def test_a_failing_feed_readback_leaves_the_feed_unchanged(
    engine: AsyncEngine,
    api: tuple[httpx.AsyncClient, CountingEngine],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _ = api
    feed = await register_feed(engine)

    async def boom(*a: object, **k: object) -> None:
        raise OperationalError("SELECT", {}, Exception("connection lost"))

    monkeypatch.setattr(feed_routes.repo, "get_feed_state", boom)
    r = await client.post(f"/api/v1/feeds/{feed.code}/{feed.entity}/pause", headers=H)
    assert r.status_code == 503
    async with transaction(engine, "test") as conn:
        enabled = (
            await conn.execute(
                text("SELECT is_enabled FROM landing.feed WHERE source_system_id = :s"),
                {"s": feed.source_system_id},
            )
        ).scalar_one()
    assert enabled is True


async def test_a_refused_control_call_still_commits_its_log_row(
    engine: AsyncEngine, api: tuple[httpx.AsyncClient, CountingEngine]
) -> None:
    client, _ = api
    feed = await register_feed(engine)
    job_id = (await client.post(JOBS, json=_body(feed), headers=H)).json()["job"]["job_id"]
    assert (await client.post(f"{JOBS}/{job_id}/cancel", headers=H)).status_code == 200
    r = await client.post(f"{JOBS}/{job_id}/pause", headers=H)  # a cancelled job cannot be paused
    assert r.status_code == 409 and r.json()["error"]["code"] == "invalid_job_state"
    async with transaction(engine, "test") as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT action, outcome, error_code FROM landing.ingest_job_control "
                    "WHERE job_id = :j ORDER BY control_id"
                ),
                {"j": job_id},
            )
        ).all()
    assert ("pause", "refused", "invalid_job_state") in [tuple(r) for r in rows]


async def test_a_readiness_timeout_discards_its_connection_instead_of_pooling_it(
    migrated_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    from cem.api.v1 import health

    eng = create_async_engine(
        migrated_url, pool_size=1, max_overflow=0, connect_args={"prepare_threshold": None}
    )
    try:
        from sqlalchemy import event

        discarded: list[str] = []
        event.listen(eng.sync_engine, "invalidate", lambda *a: discarded.append("invalidate"))
        monkeypatch.setattr(health, "READY_TIMEOUT_S", 0.3)
        monkeypatch.setattr(health, "_READY_SQL", text("SELECT pg_sleep(30)"))
        app: FastAPI = create_app(
            Settings(_env_file=None, api_keys=f"dashboards:operate:{APP_KEY}"),  # type: ignore[call-arg]
            configure_logs=False,
        )
        app.dependency_overrides[get_engine] = lambda: eng
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r = await client.get("/api/v1/health/ready")
        assert r.status_code == 503 and r.json()["error"]["code"] == "not_ready"
        assert r.headers["Retry-After"]
        await asyncio.wait({app.state.ready_task}, timeout=30)  # the background drain
        # the cancelled connection was invalidated (its socket closed), not returned to the pool
        assert discarded == ["invalidate"]
        assert eng.pool.checkedout() == 0  # type: ignore[attr-defined]
        async with eng.connect() as conn:  # and the pool still serves a fresh connection
            assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
    finally:
        await eng.dispose()


async def test_readiness_answers_at_its_bound_when_the_database_goes_silent(
    migrated_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A black-holing proxy in front of PostgreSQL, frozen after one good probe (a warm pool, the
    failover case): the 503 comes at the bound, not after the driver's cancel and drain (about
    15 s in all), and no second connection is taken while the first drains."""
    import time

    from sqlalchemy import make_url
    from sqlalchemy.ext.asyncio import create_async_engine

    from cem.api.v1 import health

    target = make_url(migrated_url)
    frozen = False

    async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                if not frozen:
                    writer.write(data)
                    await writer.drain()
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            writer.close()

    async def handle(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        ur, uw = await asyncio.open_connection(target.host, target.port)
        await asyncio.gather(pipe(r, uw), pipe(ur, w))

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    eng = create_async_engine(
        target.set(host="127.0.0.1", port=port),
        pool_size=1, max_overflow=0, pool_pre_ping=True,
        connect_args={"prepare_threshold": None},
    )  # fmt: skip
    try:
        monkeypatch.setattr(health, "READY_TIMEOUT_S", 1.0)
        app: FastAPI = create_app(
            Settings(_env_file=None, api_keys=f"dashboards:operate:{APP_KEY}"),  # type: ignore[call-arg]
            configure_logs=False,
        )
        app.dependency_overrides[get_engine] = lambda: eng
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/api/v1/health/ready")).status_code == 200
            frozen = True
            started = time.monotonic()
            r = await client.get("/api/v1/health/ready")
            assert r.status_code == 503 and time.monotonic() - started < 3
            started = time.monotonic()
            r = await client.get("/api/v1/health/ready")  # still draining: no second connection
            assert r.status_code == 503 and time.monotonic() - started < 0.5
            assert eng.pool.checkedout() <= 1  # type: ignore[attr-defined]
            done, _ = await asyncio.wait({app.state.ready_task}, timeout=40)
            assert done
    finally:
        server.close()
        await eng.dispose()


READ_PATH = "/api/v1/ingest/jobs"


async def test_read_over_the_statement_timeout_is_cancelled_as_503_and_connection_stays_healthy(
    engine: AsyncEngine,
) -> None:
    app: FastAPI = create_app(
        Settings(  # type: ignore[call-arg]
            _env_file=None,
            api_keys=f"dashboards:operate:{APP_KEY}",
            api_read_statement_timeout_ms=200,
        ),
        configure_logs=False,
    )
    # One pooled connection, so the check below must reuse the connection the cancelled read used.
    single = create_async_engine(
        engine.url, pool_size=1, max_overflow=0, connect_args={"prepare_threshold": None}
    )
    app.dependency_overrides[get_engine] = lambda: single

    @app.get("/api/v1/_test/slow-read")
    async def slow_read(conn: ReadConn) -> dict[str, int]:
        await conn.execute(text("SELECT pg_sleep(5)"))
        return {}

    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        started = asyncio.get_running_loop().time()
        r = await client.get("/api/v1/_test/slow-read", headers=auth())
        assert asyncio.get_running_loop().time() - started < 4
        assert r.status_code == 503
        assert r.json()["error"]["code"] == "query_timeout"  # not an outage: the query was too slow
        assert "Retry-After" not in r.headers  # the same request would be cancelled again
        # The pooled connection comes back healthy and the timeout did not leak to the session.
        async with single.connect() as conn:
            assert (
                await conn.execute(text("SELECT current_setting('statement_timeout')"))
            ).scalar_one() in (
                "0",
                "0ms",
            )
        ok = await client.get(READ_PATH, headers=auth())
        assert ok.status_code == 200
    await single.dispose()


async def test_write_transaction_is_not_bounded_by_the_read_timeout(engine: AsyncEngine) -> None:
    async with transaction(engine, "test") as conn:
        await conn.execute(text("SELECT pg_sleep(0.4)"))
        assert (
            await conn.execute(text("SELECT current_setting('statement_timeout')"))
        ).scalar_one() in (
            "0",
            "0ms",
        )
    async with transaction(engine, "test", statement_timeout_ms=100) as conn:
        with pytest.raises(OperationalError):
            await conn.execute(text("SELECT pg_sleep(1)"))
