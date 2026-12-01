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


class ResponseError(RuntimeError):
    """The endpoint answered with something a loader cannot use (too big, too slow, bad shape)."""

    safe_to_store = True  # messages name limits and shapes, never content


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
    """One source system's gate (concurrency cap, rate limit) and shared client.

    Every exchange runs under ``total_timeout_s``, started AFTER the wait for the permit and the
    rate-limit token: the client's own timeout is per read, so a server dripping a byte at a time
    never trips it and would hold the permit for ever. Pause and cancel act only between pages.
    """

    client: httpx.AsyncClient
    bucket: TokenBucket
    semaphore: asyncio.Semaphore
    total_timeout_s: float = 300.0

    async def request(
        self, method: str, url: str | httpx.URL, *, max_bytes: int | None = None, **kwargs: Any
    ) -> httpx.Response:
        """Send one request and return the whole response (the status is not checked).

        ``max_bytes`` streams the body through a limit and raises ``ResponseError`` past it; the
        returned response is a plain one holding the decoded body."""
        async with self.semaphore:
            await self.bucket.acquire()
            try:
                async with asyncio.timeout(self.total_timeout_s):
                    if max_bytes is None:
                        return await self.client.request(method, url, **kwargs)
                    response, body = await self._stream(
                        method, url, max_bytes, raise_status=False, **kwargs
                    )
            except TimeoutError:
                raise self._too_slow() from None
        headers = [
            (k, v)
            for k, v in response.headers.multi_items()
            if k.lower() not in ("content-encoding", "content-length", "transfer-encoding")
        ]
        return httpx.Response(
            response.status_code, headers=headers, content=body, request=response.request
        )

    async def read_bounded(
        self, method: str, url: str | httpx.URL, *, max_bytes: int, **kwargs: Any
    ) -> bytes:
        """The decoded body of a successful response, read through a byte limit.

        Raises ``httpx.HTTPStatusError`` for a 4xx/5xx before reading the body, and
        ``ResponseError`` past ``max_bytes`` (a declared Content-Length over it is refused before
        the body is read) or past the total deadline."""
        async with self.semaphore:
            await self.bucket.acquire()
            try:
                async with asyncio.timeout(self.total_timeout_s):
                    _, body = await self._stream(
                        method, url, max_bytes, raise_status=True, **kwargs
                    )
            except TimeoutError:
                raise self._too_slow() from None
        return body

    def _too_slow(self) -> ResponseError:
        return ResponseError(
            f"the exchange exceeded the total time limit of {self.total_timeout_s:g} s"
        )

    async def _stream(
        self,
        method: str,
        url: str | httpx.URL,
        max_bytes: int,
        *,
        raise_status: bool,
        **kwargs: Any,
    ) -> tuple[httpx.Response, bytes]:
        too_big = ResponseError(f"response is larger than {max_bytes} bytes")
        async with self.client.stream(method, url, **kwargs) as response:
            if raise_status:
                response.raise_for_status()
            declared = response.headers.get("content-length", "")
            # HEAD, 204 and 304 declare a length but carry no body: nothing to refuse.
            has_body = method.upper() != "HEAD" and response.status_code not in (204, 304)
            if has_body and _declares_more_than(declared, max_bytes):
                raise too_big
            chunks: list[bytes] = []
            size = 0
            async for chunk in response.aiter_bytes():
                size += len(chunk)
                if size > max_bytes:
                    raise too_big
                chunks.append(chunk)
        return response, b"".join(chunks)


def _declares_more_than(declared: str, limit: int) -> bool:
    """Whether a ``Content-Length`` value is all digits and over ``limit`` (no ``int`` of a value
    longer than the limit's own digits: Python refuses a string of over 4300 digits)."""
    if not (declared.isascii() and declared.isdigit()):
        return False
    digits = declared.lstrip("0")
    return len(digits) > len(str(limit)) or int(digits or "0") > limit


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
        return SourceSession(self._clients[ckey], bucket, sem, self._settings.http_total_timeout_s)

    async def aclose(self) -> None:
        clients, self._clients = list(self._clients.values()), {}
        for client in clients:
            await client.aclose()
