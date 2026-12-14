"""HTTP API.

  GET  /health
  GET  /products
  POST /orders                          Idempotency-Key header supported (pgbaton)
  GET  /orders/{id}
  GET  /dashboard                       operations dashboard (reads /admin/stats)
  GET  /admin/stats?window=15m|1h|24h
  GET  /admin/jobs?status=dead          outbox messages
  POST /admin/jobs/{id}/retry           a fresh round of attempts for an order's failed messages
  POST /admin/orders/{id}/cancel        cancel an order the warehouse doesn't have yet: release
                                        its stock, and refund it if it was paid
  POST /admin/orders/{id}/refund        refund a paid order in full
  POST /admin/scheduled/{name}/run      run a scheduled job on the next check
  POST /admin/products/{sku}/restock    {"quantity": 10}

When ADMIN_TOKEN is set, /admin/* requires `Authorization: Bearer <token>`.
"""

import hmac
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib.resources import files
from typing import Any

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response
from pgbaton import jobs

from checkout.db import Runtime
from checkout.orders import (
    CheckoutError,
    Refused,
    cancel_order,
    get_order,
    place_order,
    refund_order,
    retry_failed_message,
)
from checkout.stats import WINDOWS, get_stats

log = logging.getLogger("checkout.api")
MAX_BODY_BYTES = 100 * 1024
DASHBOARD_FILES = {
    "/dashboard": ("index.html", "text/html; charset=utf-8"),
    "/dashboard/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/dashboard/styles.css": ("styles.css", "text/css; charset=utf-8"),
}
DASHBOARD_HEADERS = {
    "cache-control": "no-cache",
    "content-security-policy": "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
    "x-content-type-options": "nosniff",
}
# Dashboard vocabulary -> pgbaton's outbox statuses.
JOB_STATUS_FILTER = {"dead": "failed", "done": "delivered", "pending": "pending",
                     "failed": "failed", "delivered": "delivered"}


def error(status: int, code: str, message: str, details: Any = None) -> JSONResponse:
    body: dict[str, Any] = {"code": code, "message": message}
    if details is not None:
        body["details"] = details
    return JSONResponse({"error": body}, status)


def create_app(runtime: Runtime, *, manage_runtime: bool = False) -> FastAPI:
    settings = runtime.settings
    pool = runtime.pool

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if manage_runtime:
            await runtime.open()
        yield
        if manage_runtime:
            await runtime.close()

    app = FastAPI(title="Checkout API", version="4.0.0", lifespan=lifespan, docs_url="/docs", redoc_url=None)

    @app.exception_handler(CheckoutError)
    async def _checkout_error(_: Request, exc: CheckoutError) -> JSONResponse:
        return error(exc.status, exc.code, exc.message, exc.details)

    @app.exception_handler(Refused)
    async def _refused(_: Request, exc: Refused) -> JSONResponse:
        return error(exc.status, exc.code, exc.message)

    @app.exception_handler(Exception)
    async def _unexpected(request: Request, exc: Exception) -> JSONResponse:
        log.exception("unhandled error on %s %s", request.method, request.url.path)
        return error(500, "internal_error", "Internal server error")

    async def require_admin(authorization: str | None = Header(default=None)) -> None:
        if not settings.admin_token:
            return
        expected = f"Bearer {settings.admin_token}".encode()
        if not authorization or not hmac.compare_digest(authorization.encode(), expected):
            raise CheckoutError(401, "unauthorized", "Admin endpoints need Authorization: Bearer <ADMIN_TOKEN>")

    async def read_json(request: Request) -> Any:
        if not request.headers.get("content-type", "").lower().startswith("application/json"):
            raise CheckoutError(415, "unsupported_media_type", "Content-Type must be application/json")
        raw = b""
        async for chunk in request.stream():
            raw += chunk
            if len(raw) > MAX_BODY_BYTES:
                raise CheckoutError(413, "payload_too_large", f"Body exceeds {MAX_BODY_BYTES} bytes")
        try:
            return json.loads(raw)
        except ValueError as exc:
            raise CheckoutError(400, "invalid_json", "Body is not valid JSON") from exc

    # ------------------------------------------------------------------ public API

    @app.get("/health")
    async def health() -> dict[str, bool]:
        async with pool.connection() as conn:
            await conn.execute("SELECT 1")
        return {"ok": True}

    @app.get("/products")
    async def products() -> dict[str, Any]:
        async with pool.connection() as conn:
            cur = await conn.execute("SELECT * FROM products ORDER BY sku")
            rows = await cur.fetchall()
        return {"products": [
            {"sku": p["sku"], "name": p["name"], "priceCents": p["price_cents"], "stockOnHand": p["stock_on_hand"],
             "stockReserved": p["stock_reserved"], "available": p["stock_on_hand"] - p["stock_reserved"]}
            for p in rows
        ]}

    @app.post("/orders")
    async def create_order(request: Request, idempotency_key: str | None = Header(default=None)) -> JSONResponse:
        body = await read_json(request)
        order, replayed = await place_order(pool, body, idempotency_key=idempotency_key)
        headers = {"location": f"/orders/{order['id']}"}
        if replayed:
            headers["idempotent-replayed"] = "true"
        else:
            log.info("order placed %s total=%s", order["id"], order["totalCents"])
        return JSONResponse(order, 200 if replayed else 201, headers=headers)

    @app.get("/orders/{order_id}")
    async def read_order(order_id: str) -> dict[str, Any]:
        async with pool.connection() as conn:
            order = await get_order(conn, order_id)
        if order is None:
            raise CheckoutError(404, "not_found", f"Order {order_id} not found")
        return order

    # ------------------------------------------------------------------ dashboard + admin

    dashboard_dir = files("checkout") / "dashboard"
    for path, (name, content_type) in DASHBOARD_FILES.items():
        def serve(name: str = name, content_type: str = content_type) -> Response:
            return Response((dashboard_dir / name).read_bytes(), media_type=content_type, headers=DASHBOARD_HEADERS)
        app.add_api_route(path, serve, methods=["GET"], include_in_schema=False)

    admin = [Depends(require_admin)]

    @app.get("/admin/stats", dependencies=admin)
    async def stats(window: str = "15m") -> JSONResponse:
        if window not in WINDOWS:
            raise CheckoutError(400, "invalid_window", f"window must be one of {', '.join(WINDOWS)}")
        async with pool.connection() as conn:
            data = await get_stats(conn, window=window, lease_seconds=settings.dispatcher_lease_seconds)
        return JSONResponse(data, headers={"cache-control": "no-store"})

    @app.get("/admin/jobs", dependencies=admin)
    async def list_jobs(status: str | None = None) -> dict[str, Any]:
        if status is not None and status not in JOB_STATUS_FILTER:
            raise CheckoutError(400, "invalid_status", f"status must be one of {', '.join(JOB_STATUS_FILTER)}")
        async with pool.connection() as conn:
            cur = await conn.execute(
                "SELECT id, key, destination, status, attempts, next_attempt_at, last_error FROM pgbaton.outbox"
                " WHERE (%(status)s::text IS NULL OR status = %(status)s) ORDER BY id DESC LIMIT 200",
                {"status": JOB_STATUS_FILTER.get(status or "")},
            )
            rows = await cur.fetchall()
        return {"jobs": [
            {"id": r["id"], "orderId": r["key"], "type": r["destination"], "status": r["status"],
             "attempts": r["attempts"], "lastError": r["last_error"]}
            for r in rows
        ]}

    @app.post("/admin/jobs/{message_id}/retry", dependencies=admin)
    async def retry_job(message_id: str) -> JSONResponse:
        if not message_id.isdigit() or len(message_id) > 18:
            raise CheckoutError(404, "not_found", f"Message {message_id} not found")
        async with pool.connection() as conn, conn.transaction():
            retried = await retry_failed_message(conn, int(message_id))
        log.info("retrying outbox message(s) %s", retried)
        return JSONResponse({"retried": retried, "status": "pending"}, 202)

    @app.post("/admin/orders/{order_id}/cancel", dependencies=admin)
    async def cancel(order_id: str) -> dict[str, Any]:
        async with pool.connection() as conn:
            async with conn.transaction():
                settled = await cancel_order(conn, order_id)
            order = await get_order(conn, order_id)
        log.info("order %s cancelled by an operator; settling message(s) %s", order_id, settled)
        return order or {}

    @app.post("/admin/orders/{order_id}/refund", dependencies=admin)
    async def refund(order_id: str) -> JSONResponse:
        async with pool.connection() as conn:
            async with conn.transaction():
                await refund_order(conn, order_id)
            order = await get_order(conn, order_id)
        log.info("refund requested for order %s", order_id)
        return JSONResponse(order or {}, 202)

    @app.post("/admin/scheduled/{name}/run", dependencies=admin)
    async def run_scheduled(name: str) -> JSONResponse:
        async with pool.connection() as conn:
            if not await jobs.atrigger(conn, name):
                raise CheckoutError(404, "not_found", f"No scheduled job named {name}")
        return JSONResponse({"queued": name}, 202)

    @app.post("/admin/products/{sku}/restock", dependencies=admin)
    async def restock(sku: str, request: Request) -> dict[str, Any]:
        body = await read_json(request)
        qty = body.get("quantity") if isinstance(body, dict) else None
        if not isinstance(qty, int) or isinstance(qty, bool) or qty < 1:
            raise CheckoutError(400, "validation_failed", "quantity must be a positive integer")
        async with pool.connection() as conn:
            cur = await conn.execute(
                "UPDATE products SET stock_on_hand = stock_on_hand + %s WHERE sku = %s"
                " RETURNING sku, stock_on_hand, stock_reserved",
                (qty, sku),
            )
            row = await cur.fetchone()
        if row is None:
            raise CheckoutError(404, "not_found", f"Unknown SKU: {sku}")
        return {"sku": row["sku"], "stockOnHand": row["stock_on_hand"], "stockReserved": row["stock_reserved"]}

    return app
