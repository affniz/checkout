"""Checkout: validate, price, check stock, and write the order plus its outbox messages
in one transaction.

pgbaton does the two hard parts:
  - aidempotent() claims the Idempotency-Key in the same transaction, so one request per
    key does the work and duplicates (even concurrent ones) get its response back;
  - aemit_many() writes the four outbox messages in the same transaction, so they
    commit if and only if the order does.
"""

import re
import secrets
from datetime import datetime
from typing import Any

import pgbaton
from pgbaton import Envelope, outbox
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

# The four side effects of an order. Each is an outbox destination with its own handler.
RESERVE_STOCK = "reserve_stock"
SEND_CONFIRMATION_EMAIL = "send_confirmation_email"
NOTIFY_WAREHOUSE = "notify_warehouse"
SYNC_BILLING = "sync_billing"
JOB_NAMES = [RESERVE_STOCK, SEND_CONFIRMATION_EMAIL, NOTIFY_WAREHOUSE, SYNC_BILLING]
TOPIC = "order.placed"

EMAIL_RE = re.compile(r"^[^\s@]+@[^\s@]+\.[^\s@]+$")
MAX_LINES = 50
MAX_QTY_PER_SKU = 1000
MAX_IDEMPOTENCY_KEY = 255  # pgbaton's limit


class CheckoutError(Exception):
    """An error that maps onto an HTTP response."""

    def __init__(self, status: int, code: str, message: str, details: Any = None) -> None:
        super().__init__(message)
        self.status, self.code, self.message, self.details = status, code, message, details


def validate_order_input(body: Any) -> tuple[str, list[tuple[str, int]]]:
    """(customer email, [(sku, quantity)] merged and sorted by sku), or a 400."""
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
    return email, sorted(quantities.items())


async def place_order(
    pool: AsyncConnectionPool, body: Any, *, idempotency_key: str | None = None
) -> tuple[dict[str, Any], bool]:
    """Place an order. Returns (order, replayed).

    With an Idempotency-Key, a repeat of the same request returns the first response
    (replayed=True) and does nothing else. A request that fails (say, out of stock) is
    not remembered, so retrying it with the same key runs it again.
    """
    email, items = validate_order_input(body)
    if idempotency_key is not None and not 1 <= len(idempotency_key) <= MAX_IDEMPOTENCY_KEY:
        raise CheckoutError(400, "invalid_idempotency_key",
                            f"Idempotency-Key must be 1-{MAX_IDEMPOTENCY_KEY} characters")

    async def work(conn: AsyncConnection) -> dict[str, Any]:
        return await _write_order(conn, email, items)

    async with pool.connection() as conn:
        if idempotency_key is None:
            async with conn.transaction():
                return await work(conn), False
        request = {"op": "place_order", "customerEmail": email, "items": items}
        try:
            return await pgbaton.aidempotent(conn, idempotency_key, request, work)
        except pgbaton.IdempotencyKeyReused as exc:
            raise CheckoutError(422, "idempotency_key_reused",
                                "This Idempotency-Key was already used with a different request body") from exc


async def _write_order(conn: AsyncConnection, email: str, items: list[tuple[str, int]]) -> dict[str, Any]:
    skus = [sku for sku, _ in items]
    # Lock the products, in a fixed order so concurrent checkouts can't deadlock.
    # Concurrent checkouts of the same product queue up here, so two of them can never
    # both see the last unit as available.
    cur = await conn.execute(
        "SELECT id, sku, name, price_cents, stock_on_hand, stock_reserved FROM products"
        " WHERE sku = ANY(%s) ORDER BY id FOR UPDATE",
        (skus,),
    )
    products = {p["sku"]: p for p in await cur.fetchall()}
    missing = [sku for sku in skus if sku not in products]
    if missing:
        raise CheckoutError(422, "unknown_sku", f"Unknown SKU: {missing[0]}", {"sku": missing[0]})

    # Quantities in orders whose reservation hasn't run yet are already promised.
    cur = await conn.execute(
        "SELECT oi.product_id, sum(oi.quantity) AS qty FROM order_items oi"
        " JOIN orders o ON o.id = oi.order_id"
        " WHERE o.stock_status = 'pending' AND oi.product_id = ANY(%s) GROUP BY oi.product_id",
        ([p["id"] for p in products.values()],),
    )
    pending = {r["product_id"]: int(r["qty"]) for r in await cur.fetchall()}
    for sku, qty in items:
        p = products[sku]
        available = max(0, p["stock_on_hand"] - p["stock_reserved"] - pending.get(p["id"], 0))
        if available < qty:
            raise CheckoutError(409, "insufficient_stock", f"Only {available} of {sku} available",
                                {"sku": sku, "available": available, "requested": qty})

    public_id = f"ord_{secrets.token_hex(8)}"
    total = sum(products[sku]["price_cents"] * qty for sku, qty in items)
    cur = await conn.execute(
        "INSERT INTO orders (public_id, customer_email, total_cents) VALUES (%s, %s, %s) RETURNING id",
        (public_id, email, total),
    )
    order_pk = (await cur.fetchone())["id"]
    async with conn.cursor() as c:
        await c.executemany(
            "INSERT INTO order_items (order_id, product_id, sku, name, quantity, unit_price_cents)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            [(order_pk, products[sku]["id"], sku, products[sku]["name"], qty, products[sku]["price_cents"])
             for sku, qty in items],
        )

    # The order's four side effects, in the same transaction as the order itself.
    await pgbaton.aemit_many(conn, [
        Envelope(TOPIC, {"order_id": public_id}, destination=name, key=public_id) for name in JOB_NAMES
    ])
    return await get_order(conn, public_id) or {}


# ---------------------------------------------------------------- operator retries


class RetryRefused(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


async def retry_failed_message(conn: AsyncConnection, message_id: int) -> list[int]:
    """Give a failed message a fresh round of attempts (pgbaton's outbox.aretry), in the
    caller's transaction. Returns the ids of the messages retried.

    An order's confirmation, shipment and invoice can't go out without its stock, so
    retrying any of its messages while its reservation has failed retries the
    reservation too, and puts the order's quantities back into "promised" stock.
    """
    cur = await conn.execute(
        "SELECT id, destination, key, status FROM pgbaton.outbox WHERE id = %s FOR UPDATE", (message_id,)
    )
    message = await cur.fetchone()
    if message is None:
        raise RetryRefused(404, "not_found", f"Message {message_id} not found")
    if message["status"] != "failed":
        raise RetryRefused(409, "not_failed", f"Message {message_id} is {message['status']}, not failed")

    ids = [message_id]
    cur = await conn.execute("SELECT stock_status FROM orders WHERE public_id = %s FOR UPDATE", (message["key"],))
    order = await cur.fetchone()
    if order is not None and order["stock_status"] == "failed":
        if message["destination"] != RESERVE_STOCK:
            cur = await conn.execute(
                "SELECT id FROM pgbaton.outbox WHERE key = %s AND destination = %s AND status = 'failed'"
                " FOR UPDATE",
                (message["key"], RESERVE_STOCK),
            )
            ids += [r["id"] for r in await cur.fetchall()]
        await conn.execute(
            "UPDATE orders SET stock_status = 'pending', stock_error = NULL, updated_at = now()"
            " WHERE public_id = %s",
            (message["key"],),
        )
    for mid in ids:
        await outbox.aretry(conn, mid)
    return ids


# ---------------------------------------------------------------- reading orders


def derive_order_status(completed: bool, job_statuses: list[str]) -> str:
    """completed | needs_attention | processing."""
    if completed:
        return "completed"
    if "failed" in job_statuses:
        return "needs_attention"
    return "processing"


async def jobs_by_order(conn: AsyncConnection, order_ids: list[str]) -> dict[str, dict[str, dict[str, Any]]]:
    """Each order's outbox messages by destination. Delivered messages are pruned after a
    while, so a missing message means a delivered one."""
    out: dict[str, dict[str, dict[str, Any]]] = {oid: {} for oid in order_ids}
    if not order_ids:
        return out
    cur = await conn.execute(
        "SELECT m.id, m.key, m.destination, m.status, m.attempts, m.next_attempt_at, m.last_error,"
        "       m.delivered_at, EXISTS (SELECT 1 FROM delivery_attempts a WHERE a.message_id = m.id"
        "                                AND a.finished_at IS NULL) AS running"
        "  FROM pgbaton.outbox m WHERE m.key = ANY(%s)",
        (order_ids,),
    )
    for r in await cur.fetchall():
        out[r["key"]][r["destination"]] = r
    return out


def _job_view(name: str, m: dict[str, Any] | None) -> dict[str, Any]:
    if m is None:
        return {"id": None, "type": name, "status": "delivered", "attempts": None,
                "nextAttemptAt": None, "lastError": None}
    return {
        "id": m["id"],
        "type": name,
        "status": m["status"],  # pgbaton's own: pending, delivered or failed
        "attempts": m["attempts"],
        "nextAttemptAt": _iso(m["next_attempt_at"]) if m["status"] == "pending" else None,
        "lastError": m["last_error"],
    }


async def get_order(conn: AsyncConnection, public_id: str) -> dict[str, Any] | None:
    cur = await conn.execute("SELECT * FROM orders WHERE public_id = %s", (public_id,))
    order = await cur.fetchone()
    if order is None:
        return None
    cur = await conn.execute(
        "SELECT sku, name, quantity, unit_price_cents FROM order_items WHERE order_id = %s ORDER BY sku",
        (order["id"],),
    )
    items = await cur.fetchall()
    messages = (await jobs_by_order(conn, [public_id]))[public_id]
    jobs = [_job_view(name, messages.get(name)) for name in JOB_NAMES]
    return {
        "id": order["public_id"],
        "status": derive_order_status(order["completed_at"] is not None, [j["status"] for j in jobs]),
        "customerEmail": order["customer_email"],
        "currency": order["currency"],
        "totalCents": order["total_cents"],
        "items": [{"sku": i["sku"], "name": i["name"], "quantity": i["quantity"],
                   "unitPriceCents": i["unit_price_cents"]} for i in items],
        "stock": {"status": order["stock_status"], "error": order["stock_error"]},
        "emailMessageId": order["email_message_id"],
        "warehouseShipmentId": order["warehouse_shipment_id"],
        "billingInvoiceId": order["billing_invoice_id"],
        "jobs": jobs,
        "createdAt": _iso(order["created_at"]),
        "completedAt": _iso(order["completed_at"]),
    }


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None
