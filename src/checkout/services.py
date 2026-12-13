"""HTTP client for the external services, with failures mapped to PgRelay's retry semantics."""

import asyncio
from typing import Any

import httpx

from pgrelay.errors import PermanentJobError, RetryableJobError

RETRYABLE_STATUSES = {408, 425, 429}


class ServiceClient:
    """Calls the email, warehouse and billing APIs.

    Every call carries an Idempotency-Key derived from the order, so when PgRelay
    retries a job (it delivers at least once) the provider returns the original
    result instead of sending a second email or creating a second invoice.
    """

    def __init__(self, http: httpx.AsyncClient, base_url: str, timeout_seconds: float) -> None:
        self.http = http
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds

    async def send_email(self, message: dict[str, Any], key: str) -> dict[str, Any]:
        return await self._post("/email/messages", message, key)

    async def create_shipment(self, shipment: dict[str, Any], key: str) -> dict[str, Any]:
        return await self._post("/warehouse/shipments", shipment, key)

    async def create_invoice(self, invoice: dict[str, Any], key: str) -> dict[str, Any]:
        return await self._post("/billing/invoices", invoice, key)

    async def _post(self, path: str, body: dict[str, Any], key: str) -> dict[str, Any]:
        try:
            # asyncio.timeout bounds the whole exchange, including a body that never arrives.
            async with asyncio.timeout(self.timeout_seconds):
                response = await self.http.post(
                    f"{self.base_url}{path}", json=body, headers={"Idempotency-Key": key},
                    timeout=self.timeout_seconds,
                )
        except (TimeoutError, httpx.TimeoutException) as exc:
            raise RetryableJobError(f"POST {path} timed out after {self.timeout_seconds:g}s") from exc
        except httpx.TransportError as exc:
            raise RetryableJobError(f"POST {path} failed: {exc!r}") from exc

        if response.is_success:
            return response.json()
        message = f"POST {path} responded {response.status_code}: {response.text[:300]}"
        if response.status_code >= 500 or response.status_code in RETRYABLE_STATUSES:
            raise RetryableJobError(message)
        raise PermanentJobError(message)
