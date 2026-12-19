"""The CEM API as the agent sees it: read-only calls with the agent's own ``read`` key.

Only GET requests exist here. No error holds the key or a response body.
"""

from __future__ import annotations

from typing import Any

import httpx

from cem.config import Settings

DEFAULT_TIMEOUT_S = 30.0


class RecordsError(Exception):
    """Base of every failure of this client."""


class RecordsConfigError(RecordsError):
    """CEM_AGENT_API_URL or CEM_AGENT_API_KEY is missing; no request was made."""


class RecordsUnavailableError(RecordsError):
    """No usable answer (transport failure, non-2xx status, unreadable body)."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class RecordsClient:
    def __init__(
        self,
        settings: Settings,
        *,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._settings = settings
        self._timeout_s = timeout_s
        self._transport = transport

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        url = (self._settings.agent_api_url or "").strip().rstrip("/")
        key = self._settings.agent_api_key
        if not url or key is None or not key.get_secret_value():
            raise RecordsConfigError("CEM_AGENT_API_URL and CEM_AGENT_API_KEY must be set")
        failure: str | None = None
        status: int | None = None
        body: Any = None
        try:
            async with httpx.AsyncClient(
                base_url=url, timeout=self._timeout_s, transport=self._transport
            ) as client:
                response = await client.get(
                    f"/api/v1{path}",
                    params=params,
                    headers={"Authorization": f"Bearer {key.get_secret_value()}"},
                )
        except httpx.HTTPError as exc:
            failure = f"CEM API request failed: {type(exc).__name__}"
        else:
            if not response.is_success:
                status = response.status_code
                failure = f"CEM API answered HTTP {status}"
            else:
                try:
                    body = response.json()
                except ValueError:
                    failure = "CEM API's answer is not JSON"
        if failure is not None:
            raise RecordsUnavailableError(failure, status)
        return body

    async def lookup(self, key: str) -> list[dict[str, Any]]:
        return await self._get("/customers/lookup", {"key": key})  # type: ignore[no-any-return]

    async def feed_health(self) -> list[dict[str, Any]]:
        return await self._get("/feeds/health")  # type: ignore[no-any-return]

    async def late_feeds(self) -> list[dict[str, Any]]:
        return await self._get("/feeds/late")  # type: ignore[no-any-return]

    async def customer_tickets(self, customer_id: int, limit: int = 20) -> dict[str, Any]:
        return await self._get(  # type: ignore[no-any-return]
            f"/customers/{customer_id}/tickets", {"limit": limit}
        )

    async def customer_contracts(self, customer_id: int) -> dict[str, Any]:
        return await self._get(f"/customers/{customer_id}/contracts")  # type: ignore[no-any-return]

    async def offboarding_gaps(self, customer_id: int) -> dict[str, Any]:
        return await self._get(  # type: ignore[no-any-return]
            f"/customers/{customer_id}/offboarding-gaps"
        )

    async def offboarding_due(self, limit: int = 50) -> dict[str, Any]:
        return await self._get("/offboarding/due", {"limit": limit})  # type: ignore[no-any-return]
