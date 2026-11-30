"""Shared per-source-system HTTP resources: client, concurrency cap, token-bucket rate limit.

Jobs of one source system run under one gate (cap + rate limit) in a process.

LIMITS ARE PER PROCESS. The semaphore and the token bucket live in this ``SessionPool`` object;
N worker processes (or N pools) against one source each get their own, so the source can see N times
the configured rate. There is deliberately no distributed rate limiting: size the limit as
(what the source tolerates) / (worker processes), per source system, with
``Settings.ingest_source_limits`` (``CEM_INGEST_SOURCE_LIMITS``) over the global defaults
``ingest_source_max_concurrency`` / ``ingest_source_rate_per_s``. Loaders that declare
the same ``bundle_key`` also share one ``httpx.AsyncClient`` (auth, connection pool); a loader with no
``bundle_key`` gets a client of its own.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import httpx

from cem.config import Settings

if TYPE_CHECKING:
    from cem.ingestion.base import Loader


class TokenBucket:
    """Reservation-style token bucket. ``reserve`` is pure given ``now`` (testable without sleeping)."""

    def __init__(
        self,
        rate_per_s: float,
        capacity: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.rate = rate_per_s
        self.capacity = capacity if capacity is not None else max(1.0, rate_per_s)
        self._tokens = self.capacity
        self._last: float | None = None
        self._clock = clock
        self._sleep = sleep

    def reserve(self, now: float) -> float:
        """Take one token; return how many seconds the caller must wait before using it."""
        if self.rate <= 0:
            return 0.0
        if self._last is not None:
            self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate)
        self._last = now
        self._tokens -= 1.0
        return 0.0 if self._tokens >= 0 else -self._tokens / self.rate

    async def acquire(self) -> None:
        wait = self.reserve(self._clock())
        if wait > 0:
            await self._sleep(wait)


@dataclass(slots=True)
class SourceSession:
    client: httpx.AsyncClient
    bucket: TokenBucket
    semaphore: asyncio.Semaphore

    async def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        async with self.semaphore:
            await self.bucket.acquire()
            return await self.client.request(method, url, **kwargs)


def default_client(settings: Settings) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        timeout=settings.ingest_http_timeout_s,
        transport=httpx.AsyncHTTPTransport(retries=2),
    )


ClientFactory = Callable[["type[Loader]", Settings], httpx.AsyncClient]


class SessionPool:
    """Per-process gates (one cap + token bucket per source system) and shared HTTP clients."""

    def __init__(self, settings: Settings, client_factory: ClientFactory | None = None) -> None:
        self._settings = settings
        self._factory = client_factory
        self._gates: dict[str, tuple[TokenBucket, asyncio.Semaphore]] = {}
        self._clients: dict[tuple[str, str], httpx.AsyncClient] = {}

    def session_for(self, loader_cls: type[Loader]) -> SourceSession:
        ss = loader_cls.source_system
        if ss not in self._gates:
            conc, rate = self._settings.source_limits(ss)
            self._gates[ss] = (TokenBucket(rate), asyncio.Semaphore(conc))
        ckey = (ss, loader_cls.bundle_key or f"entity:{loader_cls.entity}")
        if ckey not in self._clients:
            make = self._factory or (lambda cls, s: cls.make_client(s))
            self._clients[ckey] = make(loader_cls, self._settings)
        bucket, sem = self._gates[ss]
        return SourceSession(self._clients[ckey], bucket, sem)

    async def aclose(self) -> None:
        clients, self._clients = list(self._clients.values()), {}
        for client in clients:
            await client.aclose()
