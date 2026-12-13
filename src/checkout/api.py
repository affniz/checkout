"""HTTP API.

  GET  /health
  GET  /products
  POST /orders                          Idempotency-Key header supported
  GET  /orders/{id}
  GET  /dashboard                       operations dashboard (reads /admin/stats)
  GET  /admin/stats?window=15m|1h|24h
  GET  /admin/jobs?status=dead
  POST /admin/jobs/{job_id}/retry       replays a dead-lettered PgRelay job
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
from uuid import UUID

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response
from sqlalchemy import select, text, update

from pgrelay.errors import JobNotFoundError, JobStateConflictError
from pgrelay.repositories.attempts import AttemptRepository
from pgrelay.repositories.jobs import JobRepository
from pgrelay.services.jobs import JobService

from checkout.db import Runtime
from checkout.models import Product
from checkout.orders import CheckoutError, get_order, place_order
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


def error(status: int, code: str, message: str, details: Any = None) -> JSONResponse:
    body: dict[str, Any] = {"code": code, "message": message}
    if details is not None:
        body["details"] = details
    return JSONResponse({"error": body}, status)


def create_app(runtime: Runtime, *, manage_runtime: bool = False) -> FastAPI:
    settings = runtime.settings

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        if manage_runtime:
            await runtime.close()

    app = FastAPI(title="Checkout API", version="2.0.0", lifespan=lifespan, docs_url="/docs", redoc_url=None)
    job_service = JobService(JobRepository(), AttemptRepository())

    @app.exception_handler(CheckoutError)
    async def _checkout_error(_: Request, exc: CheckoutError) -> JSONResponse:
        return error(exc.status, exc.code, exc.message, exc.details)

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
        async with runtime.session_factory() as session:
            await session.execute(text("SELECT 1"))
        return {"ok": True}

    @app.get("/products")
    async def products() -> dict[str, Any]:
        async with runtime.session_factory() as session:
            rows = (await session.scalars(select(Product).order_by(Product.sku))).all()
        return {"products": [
            {"sku": p.sku, "name": p.name, "priceCents": p.price_cents, "stockOnHand": p.stock_on_hand,
             "stockReserved": p.stock_reserved, "available": p.stock_on_hand - p.stock_reserved}
            for p in rows
        ]}

    @app.post("/orders")
    async def create_order(request: Request, idempotency_key: str | None = Header(default=None)) -> JSONResponse:
        if idempotency_key is not None and not 8 <= len(idempotency_key) <= 200:
            raise CheckoutError(400, "invalid_idempotency_key", "Idempotency-Key must be 8-200 characters")
        body = await read_json(request)
        order, replayed = await place_order(
            runtime.session_factory, runtime.relay, body,
            idempotency_key=idempotency_key, queue_name=settings.queue_name,
            max_attempts=settings.job_max_attempts, timeout_seconds=settings.job_timeout_seconds,
        )
        headers = {"location": f"/orders/{order['id']}"}
        if replayed:
            headers["idempotent-replayed"] = "true"
        else:
            log.info("order placed %s total=%s", order["id"], order["totalCents"])
        return JSONResponse(order, 200 if replayed else 201, headers=headers)

    @app.get("/orders/{order_id}")
    async def read_order(order_id: str) -> dict[str, Any]:
        async with runtime.session_factory() as session:
            order = await get_order(session, order_id)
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
        async with runtime.session_factory() as session:
            data = await get_stats(session, window=window, queue=settings.queue_name)
        return JSONResponse(data, headers={"cache-control": "no-store"})

    @app.get("/admin/jobs", dependencies=admin)
    async def list_jobs(status: str | None = None) -> dict[str, Any]:
        pgrelay_status = {"dead": "dead_letter", "running": "leased", "done": "succeeded"}.get(status or "", status)
        async with runtime.session_factory() as session:
            result = await job_service.list_jobs(
                session, status=pgrelay_status, queue_name=settings.queue_name, kind=None, name=None,
                dedupe_key=None, limit=200, offset=0, include_total=False,
            )
        return {"jobs": [
            {"id": str(j.id), "orderId": j.dedupe_key, "type": j.name, "status": j.status,
             "attempts": j.attempt_count, "maxAttempts": j.max_attempts, "lastError": j.last_error_message}
            for j in result.items
        ]}

    @app.post("/admin/jobs/{job_id}/retry", dependencies=admin)
    async def retry_job(job_id: str) -> JSONResponse:
        try:
            uuid = UUID(job_id)
        except ValueError as exc:
            raise CheckoutError(404, "not_found", f"Job {job_id} not found") from exc
        async with runtime.session_factory() as session, session.begin():
            try:
                replay = await job_service.replay(session, job_id=uuid, force=False)
            except JobNotFoundError as exc:
                raise CheckoutError(404, "not_found", f"Job {job_id} not found") from exc
            except JobStateConflictError as exc:
                raise CheckoutError(409, "not_dead", f"Job {job_id} cannot be retried: {exc}") from exc
        log.info("replayed job %s as %s", job_id, replay.new_job_id)
        return JSONResponse({"id": str(replay.new_job_id), "replayOf": job_id, "status": replay.status}, 202)

    @app.post("/admin/products/{sku}/restock", dependencies=admin)
    async def restock(sku: str, request: Request) -> dict[str, Any]:
        body = await read_json(request)
        qty = body.get("quantity") if isinstance(body, dict) else None
        if not isinstance(qty, int) or isinstance(qty, bool) or qty < 1:
            raise CheckoutError(400, "validation_failed", "quantity must be a positive integer")
        async with runtime.session_factory() as session, session.begin():
            row = (await session.execute(
                update(Product).where(Product.sku == sku)
                .values(stock_on_hand=Product.stock_on_hand + qty)
                .returning(Product.sku, Product.stock_on_hand, Product.stock_reserved)
            )).one_or_none()
        if row is None:
            raise CheckoutError(404, "not_found", f"Unknown SKU: {sku}")
        return {"sku": row.sku, "stockOnHand": row.stock_on_hand, "stockReserved": row.stock_reserved}

    return app
