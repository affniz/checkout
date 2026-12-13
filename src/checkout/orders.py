"""Checkout: validate, price, check stock, and write the order plus its PgRelay jobs atomically."""

import hashlib
import json
import re
import secrets
from dataclasses import dataclass
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pgrelay.sdk.client import PgRelayClient

from checkout.models import Order, OrderItem, Product

# The four side effects of an order. All are enqueued in the checkout transaction.
# reserve_stock runs first (higher priority); the others wait for the reservation
# inside their handlers, because PgRelay has no job-to-job dependencies.
RESERVE_STOCK = "reserve_stock"
SEND_CONFIRMATION_EMAIL = "send_confirmation_email"
NOTIFY_WAREHOUSE = "notify_warehouse"
SYNC_BILLING = "sync_billing"
ORDER_JOBS: list[tuple[str, int]] = [
    (RESERVE_STOCK, 10),
    (SEND_CONFIRMATION_EMAIL, 0),
    (NOTIFY_WAREHOUSE, 0),
    (SYNC_BILLING, 0),
]
JOB_NAMES = [name for name, _ in ORDER_JOBS]

EMAIL_RE = re.compile(r"^[^\s@]+@[^\s@]+\.[^\s@]+$")
MAX_LINES = 50
MAX_QTY_PER_SKU = 1000


class CheckoutError(Exception):
    """An error that maps onto an HTTP response."""

    def __init__(self, status: int, code: str, message: str, details: Any = None) -> None:
        super().__init__(message)
        self.status, self.code, self.message, self.details = status, code, message, details


@dataclass(frozen=True)
class OrderRequest:
    customer_email: str
    items: list[tuple[str, int]]  # (sku, quantity), merged and sorted by sku

    def canonical(self) -> str:
        return json.dumps({"customerEmail": self.customer_email, "items": self.items}, separators=(",", ":"))


def validate_order_input(body: Any) -> OrderRequest:
    if not isinstance(body, dict):
        raise CheckoutError(400, "invalid_body", "Request body must be a JSON object")
    errors: list[dict[str, str]] = []
    email = body.get("customerEmail")
    email = email.strip().lower() if isinstance(email, str) else ""
    if not EMAIL_RE.match(email):
        errors.append({"field": "customerEmail", "message": "must be a valid email address"})

    quantities: dict[str, int] = {}
    items = body.get("items")
    if not isinstance(items, list) or not items:
        errors.append({"field": "items", "message": "must be a non-empty array"})
    elif len(items) > MAX_LINES:
        errors.append({"field": "items", "message": f"must contain at most {MAX_LINES} lines"})
    else:
        for i, item in enumerate(items):
            item = item if isinstance(item, dict) else {}
            sku = item.get("sku").strip() if isinstance(item.get("sku"), str) else ""
            qty = item.get("quantity")
            valid_qty = isinstance(qty, int) and not isinstance(qty, bool) and qty > 0
            if not sku:
                errors.append({"field": f"items[{i}].sku", "message": "is required"})
            if not valid_qty:
                errors.append({"field": f"items[{i}].quantity", "message": "must be a positive integer"})
            if sku and valid_qty:
                quantities[sku] = quantities.get(sku, 0) + qty
        for sku, qty in quantities.items():
            if qty > MAX_QTY_PER_SKU:
                errors.append({"field": "items", "message": f"quantity for {sku} exceeds {MAX_QTY_PER_SKU}"})

    if errors:
        raise CheckoutError(400, "validation_failed", "Request validation failed", errors)
    return OrderRequest(email, sorted(quantities.items()))


async def place_order(
    session_factory: async_sessionmaker[AsyncSession],
    relay: PgRelayClient,
    body: Any,
    *,
    idempotency_key: str | None = None,
    queue_name: str = "orders",
    max_attempts: int = 8,
    timeout_seconds: int = 30,
) -> tuple[dict[str, Any], bool]:
    """Place an order. Returns (order, replayed).

    The order, its items and all four PgRelay jobs are written in ONE PostgreSQL
    transaction: PgRelay's SDK inserts the jobs through our own session, so they
    commit or roll back together with the order.
    """
    request = validate_order_input(body)
    request_hash = hashlib.sha256(request.canonical().encode()).hexdigest()

    try:
        async with session_factory() as session, session.begin():
            if idempotency_key:
                existing = await _find_by_idempotency_key(session, idempotency_key, request_hash)
                if existing:
                    return await get_order(session, existing) or {}, True
            public_id = await _write_order(session, relay, request, request_hash, idempotency_key,
                                           queue_name, max_attempts, timeout_seconds)
    except IntegrityError:
        # A concurrent request with the same Idempotency-Key committed first.
        if not idempotency_key:
            raise
        async with session_factory() as session:
            existing = await _find_by_idempotency_key(session, idempotency_key, request_hash)
            if not existing:
                raise
            return await get_order(session, existing) or {}, True

    async with session_factory() as session:
        return await get_order(session, public_id) or {}, False


async def _find_by_idempotency_key(session: AsyncSession, key: str, request_hash: str) -> str | None:
    row = (await session.execute(
        select(Order.public_id, Order.request_hash).where(Order.idempotency_key == key)
    )).one_or_none()
    if row is None:
        return None
    if row.request_hash != request_hash:
        raise CheckoutError(422, "idempotency_key_reused",
                            "This Idempotency-Key was already used with a different request body")
    return row.public_id


async def _write_order(
    session: AsyncSession,
    relay: PgRelayClient,
    request: OrderRequest,
    request_hash: str,
    idempotency_key: str | None,
    queue_name: str,
    max_attempts: int,
    timeout_seconds: int,
) -> str:
    skus = [sku for sku, _ in request.items]
    # Lock the products (in a fixed order, so concurrent checkouts can't deadlock).
    # Concurrent checkouts of the same product queue up here, so two of them
    # can never both see the last unit as available.
    products = {
        p.sku: p
        for p in (await session.scalars(
            select(Product).where(Product.sku.in_(skus)).order_by(Product.id).with_for_update()
        )).all()
    }
    missing = [sku for sku in skus if sku not in products]
    if missing:
        raise CheckoutError(422, "unknown_sku", f"Unknown SKU: {missing[0]}", {"sku": missing[0]})

    # Quantities in orders whose reserve_stock job hasn't run yet are already promised.
    pending_rows = await session.execute(
        select(OrderItem.product_id, func.sum(OrderItem.quantity))
        .join(Order, Order.id == OrderItem.order_id)
        .where(Order.stock_status == "pending", OrderItem.product_id.in_([p.id for p in products.values()]))
        .group_by(OrderItem.product_id)
    )
    pending = {pid: int(qty) for pid, qty in pending_rows.all()}
    for sku, qty in request.items:
        p = products[sku]
        available = p.stock_on_hand - p.stock_reserved - pending.get(p.id, 0)
        if available < qty:
            raise CheckoutError(409, "insufficient_stock", f"Only {max(available, 0)} of {sku} available",
                                {"sku": sku, "available": max(available, 0), "requested": qty})

    public_id = f"ord_{secrets.token_hex(8)}"
    order = Order(
        public_id=public_id,
        idempotency_key=idempotency_key,
        request_hash=request_hash,
        customer_email=request.customer_email,
        total_cents=sum(products[sku].price_cents * qty for sku, qty in request.items),
    )
    session.add(order)
    await session.flush()
    session.add_all(
        OrderItem(order_id=order.id, product_id=products[sku].id, sku=sku, name=products[sku].name,
                  quantity=qty, unit_price_cents=products[sku].price_cents)
        for sku, qty in request.items
    )
    await session.flush()

    for name, priority in ORDER_JOBS:
        await relay.enqueue_handler(
            session=session,
            name=name,
            payload={"order_id": public_id},
            queue_name=queue_name,
            priority=priority,
            max_attempts=max_attempts,
            timeout_seconds=timeout_seconds,
            idempotency_key=f"{public_id}:{name}",  # one job per order and type, even if retried
            dedupe_key=public_id,                    # lets us find an order's jobs (indexed)
            metadata={"order_id": public_id},
        )
    return public_id


# ---------------------------------------------------------------- reading orders

PGRELAY_TO_STATE = {"pending": "pending", "leased": "running", "succeeded": "done",
                    "dead_letter": "dead", "cancelled": "cancelled"}

# For each order and job type, the most recent PgRelay job (a replay supersedes the dead original).
LATEST_JOBS_SQL = """
SELECT DISTINCT ON (dedupe_key, name)
       id, dedupe_key, name, status, attempt_count, max_attempts, available_at,
       last_error_type, last_error_message, completed_at, created_at
FROM pgrelay_job
WHERE dedupe_key = ANY(:order_ids)
ORDER BY dedupe_key, name, created_at DESC
"""


def derive_order_status(job_statuses: list[str]) -> str:
    """processing | completed | needs_attention, from the latest job of each type."""
    if any(s in ("dead_letter", "cancelled") for s in job_statuses):
        return "needs_attention"
    if len(job_statuses) == len(ORDER_JOBS) and all(s == "succeeded" for s in job_statuses):
        return "completed"
    return "processing"


async def latest_jobs_by_order(session: AsyncSession, order_ids: list[str]) -> dict[str, dict[str, Any]]:
    if not order_ids:
        return {}
    rows = (await session.execute(text(LATEST_JOBS_SQL), {"order_ids": order_ids})).mappings().all()
    out: dict[str, dict[str, Any]] = {oid: {} for oid in order_ids}
    for r in rows:
        out[r["dedupe_key"]][r["name"]] = dict(r)
    return out


async def get_order(session: AsyncSession, public_id: str) -> dict[str, Any] | None:
    order = await session.scalar(select(Order).where(Order.public_id == public_id))
    if order is None:
        return None
    items = (await session.scalars(
        select(OrderItem).where(OrderItem.order_id == order.id).order_by(OrderItem.sku)
    )).all()
    jobs = (await latest_jobs_by_order(session, [public_id]))[public_id]
    ordered = [jobs[name] for name in JOB_NAMES if name in jobs]
    return {
        "id": order.public_id,
        "status": derive_order_status([j["status"] for j in ordered]),
        "customerEmail": order.customer_email,
        "currency": order.currency,
        "totalCents": order.total_cents,
        "items": [{"sku": i.sku, "name": i.name, "quantity": i.quantity, "unitPriceCents": i.unit_price_cents}
                  for i in items],
        "stock": {"status": order.stock_status, "error": order.stock_error},
        "emailMessageId": order.email_message_id,
        "warehouseShipmentId": order.warehouse_shipment_id,
        "billingInvoiceId": order.billing_invoice_id,
        "jobs": [
            {
                "id": str(j["id"]),
                "type": j["name"],
                "status": j["status"],  # PgRelay's own status
                "attempts": j["attempt_count"],
                "maxAttempts": j["max_attempts"],
                "nextRunAt": j["available_at"].isoformat() if j["status"] == "pending" else None,
                "lastError": f"{j['last_error_type']}: {j['last_error_message']}" if j["last_error_type"] else None,
            }
            for j in ordered
        ],
        "createdAt": order.created_at.isoformat(),
    }
