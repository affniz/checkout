"""Stand-ins for the payment provider, email provider, warehouse API and billing API.

Like real providers they honour Idempotency-Key headers: the same key with the
same body replays the original response. Failures can be injected randomly
(failure_rate) or queued deterministically (POST /_faults):

  error_before  503 before doing anything
  error_after   the work IS done, then 500 (a retry must not duplicate it)
  timeout       the work IS done, then the response hangs
  reject        400, a permanent failure (queued faults only)

Payments are declined (402) for these test payment methods, and taken for any other:

  pm_card_declined            generic_decline
  pm_card_insufficient_funds  insufficient_funds

A refund (POST /refunds) must name a payment the fake took, for at most its amount.

GET /_state shows everything received; POST /_reset clears it.
"""

import asyncio
import hashlib
import json
import random
import secrets
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

SERVICES = ("payments", "refunds", "email", "warehouse", "billing")
DECLINES = {"pm_card_declined": "generic_decline", "pm_card_insufficient_funds": "insufficient_funds"}
MODES = ("error_before", "error_after", "timeout", "reject")


def _id(prefix: str) -> str:
    return f"{prefix}_{secrets.token_hex(6)}"


@dataclass
class FakeState:
    failure_rate: float = 0.0
    latency_ms: int = 0
    hang_seconds: float = 30.0
    rng: random.Random = field(default_factory=random.Random)
    payments: list[dict[str, Any]] = field(default_factory=list)
    refunds: list[dict[str, Any]] = field(default_factory=list)
    emails: list[dict[str, Any]] = field(default_factory=list)
    shipments: list[dict[str, Any]] = field(default_factory=list)
    invoices: list[dict[str, Any]] = field(default_factory=list)
    requests: list[dict[str, Any]] = field(default_factory=list)
    idempotency: dict[str, tuple[str, int, dict[str, Any]]] = field(default_factory=dict)
    faults: list[tuple[str, str]] = field(default_factory=list)

    def inject_fault(self, service: str, mode: str = "error_before", count: int = 1) -> None:
        if service not in SERVICES or mode not in MODES:
            raise ValueError(f"unknown service {service!r} or mode {mode!r}")
        self.faults.extend([(service, mode)] * count)

    def take_fault(self, service: str) -> str | None:
        for i, (s, mode) in enumerate(self.faults):
            if s == service:
                del self.faults[i]
                return mode
        if self.failure_rate and self.rng.random() < self.failure_rate:
            return self.rng.choice(MODES[:3])
        return None

    def reset(self) -> None:
        for items in (self.payments, self.refunds, self.emails, self.shipments, self.invoices, self.requests, self.faults):
            items.clear()
        self.idempotency.clear()

    def snapshot(self) -> dict[str, Any]:
        return {"payments": self.payments, "refunds": self.refunds, "emails": self.emails, "shipments": self.shipments, "invoices": self.invoices,
                "requests": self.requests, "queuedFaults": len(self.faults)}


def create_fake_services(
    *, failure_rate: float = 0.0, latency_ms: int = 0, hang_seconds: float = 30.0, seed: int | None = None
) -> FastAPI:
    state = FakeState(failure_rate=failure_rate, latency_ms=latency_ms, hang_seconds=hang_seconds,
                      rng=random.Random(seed))
    app = FastAPI(title="Fake payments / email / warehouse / billing", docs_url=None, redoc_url=None)
    app.state.fake = state

    def validate_payment(b: dict[str, Any]) -> str | None:
        amount = b.get("amountCents")
        ok = (isinstance(b.get("orderRef"), str) and isinstance(b.get("paymentMethod"), str)
              and isinstance(b.get("currency"), str) and isinstance(amount, int) and amount >= 0)
        return None if ok else "orderRef, amountCents, currency and paymentMethod are required"

    def handle_payment(b: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if decline := DECLINES.get(b["paymentMethod"]):
            return 402, {"error": "card_declined", "declineCode": decline,
                         "message": f"The card was declined ({decline.replace('_', ' ')})"}
        pay = {"paymentId": _id("pay"), "orderRef": b["orderRef"], "amountCents": b["amountCents"],
               "currency": b["currency"], "status": "succeeded"}
        state.payments.append(pay)
        return 201, {"paymentId": pay["paymentId"], "status": "succeeded"}

    def validate_refund(b: dict[str, Any]) -> str | None:
        amount = b.get("amountCents")
        ok = isinstance(b.get("paymentId"), str) and isinstance(amount, int) and amount > 0
        return None if ok else "paymentId and a positive amountCents are required"

    def handle_refund(b: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        payment = next((p for p in state.payments if p["paymentId"] == b["paymentId"]), None)
        if payment is None:
            return 404, {"error": "payment_not_found"}
        refunded = sum(r["amountCents"] for r in state.refunds if r["paymentId"] == b["paymentId"])
        if refunded + b["amountCents"] > payment["amountCents"]:
            return 400, {"error": "amount_exceeds_payment"}
        ref = {"refundId": _id("re"), "paymentId": b["paymentId"], "amountCents": b["amountCents"],
               "status": "succeeded"}
        state.refunds.append(ref)
        return 201, {"refundId": ref["refundId"], "status": "succeeded"}

    def validate_email(b: dict[str, Any]) -> str | None:
        ok = all(isinstance(b.get(k), str) for k in ("to", "subject", "text"))
        return None if ok else "to, subject and text are required"

    def handle_email(b: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        msg = {"messageId": _id("msg"), "to": b["to"], "subject": b["subject"], "text": b["text"]}
        state.emails.append(msg)
        return 202, {"messageId": msg["messageId"], "status": "queued"}

    def validate_shipment(b: dict[str, Any]) -> str | None:
        ok = isinstance(b.get("orderRef"), str) and isinstance(b.get("items"), list) and b["items"]
        return None if ok else "orderRef and items are required"

    def handle_shipment(b: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        shp = {"shipmentId": _id("shp"), "orderRef": b["orderRef"], "items": b["items"], "status": "awaiting_pick"}
        state.shipments.append(shp)
        return 201, {"shipmentId": shp["shipmentId"], "status": shp["status"]}

    def validate_invoice(b: dict[str, Any]) -> str | None:
        if not isinstance(b.get("externalRef"), str) or not isinstance(b.get("lines"), list):
            return "externalRef and lines are required"
        total = sum(line["quantity"] * line["unitAmountCents"] for line in b["lines"])
        return None if total == b.get("totalCents") else f"totalCents {b.get('totalCents')} != sum of lines {total}"

    def handle_invoice(b: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        inv = {"invoiceId": _id("in"), "externalRef": b["externalRef"], "customerEmail": b.get("customerEmail"),
               "totalCents": b["totalCents"], "currency": b.get("currency"), "status": "open"}
        state.invoices.append(inv)
        return 201, {"invoiceId": inv["invoiceId"], "status": "open"}

    Validator = Callable[[dict[str, Any]], str | None]
    Handler = Callable[[dict[str, Any]], tuple[int, dict[str, Any]]]

    def endpoint(path: str, service: str, validate: Validator, handle: Handler, require_key: bool = False) -> None:
        @app.post(path)
        async def _endpoint(request: Request) -> JSONResponse:
            raw = await request.body()
            try:
                body = json.loads(raw)
            except ValueError:
                return JSONResponse({"error": "invalid_json"}, 400)
            key = request.headers.get("idempotency-key")
            state.requests.append({"path": path, "idempotencyKey": key})
            if state.latency_ms:
                await asyncio.sleep(state.latency_ms / 1000)
            if require_key and not key:
                return JSONResponse({"error": "idempotency_key_required"}, 400)
            if not isinstance(body, dict) or (problem := validate(body)):
                return JSONResponse({"error": "validation_failed", "message": problem or "body must be an object"}, 400)

            fault = state.take_fault(service)
            if fault == "error_before":
                return JSONResponse({"error": "service_unavailable"}, 503)
            if fault == "reject":
                return JSONResponse({"error": "rejected", "message": "request rejected by provider"}, 400)

            digest = hashlib.sha256(raw).hexdigest()
            cache_key = f"{path}|{key}" if key else None
            headers = {}
            if cache_key and cache_key in state.idempotency:
                cached_digest, status, payload = state.idempotency[cache_key]
                if cached_digest != digest:
                    return JSONResponse({"error": "idempotency_key_reused_with_different_body"}, 422)
                headers["Idempotent-Replayed"] = "true"
            else:
                status, payload = handle(body)
                if cache_key:
                    state.idempotency[cache_key] = (digest, status, payload)

            if fault == "error_after":
                return JSONResponse({"error": "internal_error"}, 500)
            if fault == "timeout":
                await asyncio.sleep(state.hang_seconds)  # the client gives up long before this
                return JSONResponse({"error": "gateway_timeout"}, 504)
            return JSONResponse(payload, status, headers=headers)

    endpoint("/payments", "payments", validate_payment, handle_payment, require_key=True)
    endpoint("/refunds", "refunds", validate_refund, handle_refund, require_key=True)
    endpoint("/email/messages", "email", validate_email, handle_email)
    endpoint("/warehouse/shipments", "warehouse", validate_shipment, handle_shipment)
    endpoint("/billing/invoices", "billing", validate_invoice, handle_invoice, require_key=True)

    @app.get("/_state")
    async def get_state() -> dict[str, Any]:
        return state.snapshot()

    @app.post("/_faults")
    async def queue_faults(request: Request) -> JSONResponse:
        body = await request.json()
        try:
            state.inject_fault(body.get("service"), body.get("mode", "error_before"), int(body.get("count", 1)))
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, 400)
        return JSONResponse({"queued": len(state.faults)})

    @app.post("/_reset")
    async def reset() -> dict[str, bool]:
        state.reset()
        return {"ok": True}

    return app
