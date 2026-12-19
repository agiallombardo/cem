"""Cube REST client for the agent's totals tools.

A request carries a short-lived HS256 token signed with ``CEM_CUBE_API_SECRET`` (hmac, no JWT
library). Cube answers ``{"error": "Continue wait"}`` while a query runs: the same request is sent
again, a bounded number of times. No error holds the secret, the token or the query text.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import time
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

from cem.config import Settings

TOKEN_TTL_S = 60
DEFAULT_TIMEOUT_S = 30.0
MAX_ATTEMPTS = 10  # one request plus nine "Continue wait" retries
WAIT_S = 1.0
MAX_WAIT_TOTAL_S = 30.0  # all "Continue wait" retries of one load together


class CubeError(Exception):
    """Base of every failure of this client."""


class CubeConfigError(CubeError):
    """A setting the call needs is missing; no request was made."""


class CubeUnavailableError(CubeError):
    """No usable answer: transport failure, a non-2xx status, an unreadable body or Cube kept waiting."""


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def sign_token(secret: str, *, now: float | None = None, ttl_s: int = TOKEN_TTL_S) -> str:
    """An HS256 JWT valid for ``ttl_s`` seconds. The claims name nothing: Cube's own rules decide access."""
    issued = int(time.time() if now is None else now)
    head = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    body = _b64(json.dumps({"iat": issued, "exp": issued + ttl_s}, separators=(",", ":")).encode())
    signature = hmac.new(secret.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()
    return f"{head}.{body}.{_b64(signature)}"


class CubeClient:
    def __init__(
        self,
        settings: Settings,
        *,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        max_wait_s: float = MAX_WAIT_TOTAL_S,
    ) -> None:
        self._settings = settings
        self._timeout_s = timeout_s
        self._transport = transport
        self._sleep = sleep
        self._clock = clock
        self._max_wait_s = max_wait_s

    async def load(self, query: dict[str, Any]) -> list[dict[str, Any]]:
        """The rows Cube returns for a REST ``query`` (``/cubejs-api/v1/load``)."""
        url = (self._settings.cube_api_url or "").strip().rstrip("/")
        secret = self._settings.cube_api_secret
        if not url or secret is None or not secret.get_secret_value():
            raise CubeConfigError("CEM_CUBE_API_URL and CEM_CUBE_API_SECRET must be set")
        failure: str | None = None
        started = self._clock()
        for attempt in range(MAX_ATTEMPTS):
            token = sign_token(secret.get_secret_value())
            body: Any = None
            try:
                async with httpx.AsyncClient(
                    base_url=url, timeout=self._timeout_s, transport=self._transport
                ) as client:
                    response = await client.get(
                        "/cubejs-api/v1/load",
                        params={"query": json.dumps(query, separators=(",", ":"))},
                        headers={"Authorization": token},
                    )
            except httpx.HTTPError as exc:
                failure = f"Cube request failed: {type(exc).__name__}"
            else:
                if not response.is_success:
                    failure = f"Cube answered HTTP {response.status_code}"
                else:
                    try:
                        body = response.json()
                    except ValueError:
                        body = None
                    if not isinstance(body, dict):
                        failure = "Cube's answer is not a JSON object"
            if failure is not None:
                # raised outside the except block: the cause holds the request and its token
                raise CubeUnavailableError(failure)
            assert isinstance(body, dict)  # noqa: S101 - narrowed above
            if body.get("error") == "Continue wait":
                if self._clock() - started + WAIT_S > self._max_wait_s:
                    break  # no time left for another wait
                if attempt + 1 < MAX_ATTEMPTS:
                    await self._sleep(WAIT_S)
                continue
            if "error" in body:
                raise CubeUnavailableError("Cube refused the query")
            data = body.get("data")
            if not isinstance(data, list) or not all(isinstance(r, dict) for r in data):
                raise CubeUnavailableError("Cube's answer holds no rows")
            return data
        raise CubeUnavailableError("Cube was still working after the last retry")
