"""Checkout: validate, price, check stock, and write the order plus its outbox messages
in one transaction. Also what operators do to orders: retry, cancel and refund.

pgbaton does the two hard parts:
  - aidempotent() claims the Idempotency-Key in the same transaction, so one request per
    key does the work and duplicates (even concurrent ones) get its response back;
  - aemit_many() writes the five outbox messages in the same transaction, so they
    commit if and only if the order does. Later changes do the same: a refund is
    requested in the transaction that cancels or refunds the order.

Locks are always taken in the same order, so these can't deadlock with each other or
with the handlers: an order's outbox messages, then the order, then its products.
"""

import re
import secrets
from datetime import datetime
from typing import Any

import pgbaton
from pgbaton import Envelope, outbox
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

# The five side effects of an order. Each is an outbox destination with its own handler.
RESERVE_STOCK = "reserve_stock"
TAKE_PAYMENT = "take_payment"
SEND_CONFIRMATION_EMAIL = "send_confirmation_email"
NOTIFY_WAREHOUSE = "notify_warehouse"
SYNC_BILLING = "sync_billing"
JOB_NAMES = [RESERVE_STOCK, TAKE_PAYMENT, SEND_CONFIRMATION_EMAIL, NOTIFY_WAREHOUSE, SYNC_BILLING]
# The jobs that only run once the order is paid.
AFTER_PAYMENT = [SEND_CONFIRMATION_EMAIL, NOTIFY_WAREHOUSE, SYNC_BILLING]
# Jobs only some orders get, emitted later in the transaction that calls for them.
SEND_PAYMENT_DECLINED_EMAIL = "send_payment_declined_email"
REFUND_PAYMENT = "refund_payment"
EXTRA_JOBS = [SEND_PAYMENT_DECLINED_EMAIL, REFUND_PAYMENT]
ALL_JOBS = JOB_NAMES + EXTRA_JOBS
# For a cancelled order: the column that shows whether the job's work was done.
EFFECT_COLUMN = {TAKE_PAYMENT: "payment_id", SEND_CONFIRMATION_EMAIL: "email_message_id",
                 NOTIFY_WAREHOUSE: "warehouse_shipment_id", SYNC_BILLING: "billing_invoice_id"}
TOPIC = "order.placed"

EMAIL_RE = re.compile(r"^[^\s@]+@[^\s@]+\.[^\s@]+$")
MAX_LINES = 50
MAX_QTY_PER_SKU = 1000
MAX_IDEMPOTENCY_KEY = 255  # pgbaton's limit
MAX_PAYMENT_METHOD = 255


class CheckoutError(Exception):
    """An error that maps onto an HTTP response."""

    def __init__(self, status: int, code: str, message: str, details: Any = None) -> None:
        super().__init__(message)
        self.status, self.code, self.message, self.details = status, code, message, details


def validate_order_input(body: Any) -> tuple[str, str, list[tuple[str, int]]]:
    """(customer email, payment method, [(sku, quantity)] merged and sorted by sku), or a 400."""
    if not isinstance(body, dict):
        raise CheckoutError(400, "invalid_body", "Request body must be a JSON object")
    errors: list[dict[str, str]] = []
    email = body.get("customerEmail")
    email = email.strip().lower() if isinstance(email, str) else ""
    if not EMAIL_RE.match(email):
        errors.append({"field": "customerEmail", "message": "must be a valid email address"})
    payment_method = body.get("paymentMethod")
    payment_method = payment_method.strip() if isinstance(payment_method, str) else ""
    if not 1 <= len(payment_method) <= MAX_PAYMENT_METHOD:
        errors.append({"field": "paymentMethod",
                       "message": f"must be a payment method token of 1-{MAX_PAYMENT_METHOD} characters"})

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
    return email, payment_method, sorted(quantities.items())


async def place_order(
    pool: AsyncConnectionPool, body: Any, *, idempotency_key: str | None = None
) -> tuple[dict[str, Any], bool]:
    """Place an order. Returns (order, replayed).

    With an Idempotency-Key, a repeat of the same request returns the first response
    (replayed=True) and does nothing else. A request that fails (say, out of stock) is
    not remembered, so retrying it with the same key runs it again.
    """
    email, payment_method, items = validate_order_input(body)
    if idempotency_key is not None and not 1 <= len(idempotency_key) <= MAX_IDEMPOTENCY_KEY:
        raise CheckoutError(400, "invalid_idempotency_key",
                            f"Idempotency-Key must be 1-{MAX_IDEMPOTENCY_KEY} characters")

    async def work(conn: AsyncConnection) -> dict[str, Any]:
        return await _write_order(conn, email, payment_method, items)

    async with pool.connection() as conn:
        if idempotency_key is None:
            async with conn.transaction():
                return await work(conn), False
        request = {"op": "place_order", "customerEmail": email, "paymentMethod": payment_method, "items": items}
        try:
            return await pgbaton.aidempotent(conn, idempotency_key, request, work)
        except pgbaton.IdempotencyKeyReused as exc:
            raise CheckoutError(422, "idempotency_key_reused",
                                "This Idempotency-Key was already used with a different request body") from exc


async def _write_order(
    conn: AsyncConnection, email: str, payment_method: str, items: list[tuple[str, int]]
) -> dict[str, Any]:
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
        "INSERT INTO orders (public_id, customer_email, payment_method, total_cents)"
        " VALUES (%s, %s, %s, %s) RETURNING id",
        (public_id, email, payment_method, total),
    )
    order_pk = (await cur.fetchone())["id"]
    async with conn.cursor() as c:
        await c.executemany(
            "INSERT INTO order_items (order_id, product_id, sku, name, quantity, unit_price_cents)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            [(order_pk, products[sku]["id"], sku, products[sku]["name"], qty, products[sku]["price_cents"])
             for sku, qty in items],
        )

    # The order's five side effects, in the same transaction as the order itself.
    await pgbaton.aemit_many(conn, [
        Envelope(TOPIC, {"order_id": public_id}, destination=name, key=public_id) for name in JOB_NAMES
    ])
    return await get_order(conn, public_id) or {}


# ---------------------------------------------------------------- stock


async def release_stock(conn: AsyncConnection, order: dict[str, Any]) -> None:
    """Give back the stock held for a cancelled order, in the caller's transaction. The
    caller holds the order's row lock."""
    if order["stock_status"] == "shipped":
        raise ValueError(f"order {order['public_id']} has shipped; its stock can't be released")
    cur = await conn.execute(
        "DELETE FROM stock_reservations WHERE order_id = %s RETURNING product_id, quantity", (order["id"],)
    )
    held = sorted((r["product_id"], r["quantity"]) for r in await cur.fetchall())
    async with conn.cursor() as c:  # products in id order, like every other writer
        await c.executemany("UPDATE products SET stock_reserved = stock_reserved - %s WHERE id = %s",
                            [(qty, product_id) for product_id, qty in held])
    # "released" also stops a pending order's quantities counting against availability.
    await conn.execute("UPDATE orders SET stock_status = 'released', updated_at = now() WHERE id = %s",
                       (order["id"],))


# ---------------------------------------------------------------- operator actions


class Refused(Exception):
    """An operator action that can't be done: maps onto an HTTP error."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


async def _lock_order(conn: AsyncConnection, public_id: str) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """Lock an order's outbox messages and then the order, in the caller's transaction."""
    cur = await conn.execute(
        "SELECT id, destination, status FROM pgbaton.outbox WHERE key = %s ORDER BY id FOR UPDATE", (public_id,)
    )
    messages = await cur.fetchall()
    cur = await conn.execute("SELECT * FROM orders WHERE public_id = %s FOR UPDATE", (public_id,))
    return messages, await cur.fetchone()


async def retry_failed_message(conn: AsyncConnection, message_id: int) -> list[int]:
    """Give a failed message a fresh round of attempts (pgbaton's outbox.aretry), in the
    caller's transaction. Returns the ids of the messages retried.

    The order's jobs depend on each other: no payment without stock, and no email,
    shipment or invoice without payment. So this retries every failed message of the
    order, and puts a failed reservation or payment back to pending. Retrying a job
    that already did its work is harmless: every handler is idempotent.
    """
    cur = await conn.execute("SELECT key FROM pgbaton.outbox WHERE id = %s", (message_id,))
    row = await cur.fetchone()
    if row is None:
        raise Refused(404, "not_found", f"Message {message_id} not found")
    messages, order = await _lock_order(conn, row["key"])
    status = next((m["status"] for m in messages if m["id"] == message_id), None)
    if status is None:
        raise Refused(404, "not_found", f"Message {message_id} not found")
    if status != "failed":
        raise Refused(409, "not_failed", f"Message {message_id} is {status}, not failed")

    if order is not None:
        await conn.execute(
            "UPDATE orders SET updated_at = now(),"
            "  stock_status = CASE WHEN stock_status = 'failed' THEN 'pending' ELSE stock_status END,"
            "  stock_error = CASE WHEN stock_status = 'failed' THEN NULL ELSE stock_error END,"
            "  payment_status = CASE WHEN payment_status = 'failed' THEN 'pending' ELSE payment_status END,"
            "  payment_error = CASE WHEN payment_status = 'failed' THEN NULL ELSE payment_error END"
            " WHERE id = %s",
            (order["id"],),
        )
    ids = [m["id"] for m in messages if m["status"] == "failed"]
    for mid in ids:
        await outbox.aretry(conn, mid)
    return ids


async def cancel_order(conn: AsyncConnection, public_id: str) -> list[int]:
    """Cancel an order, in the caller's transaction: release its stock and, if it was
    paid, refund the payment. Possible until the warehouse has been asked to ship it;
    after that, refund_order() gives the money back.

    Its failed messages get one more attempt, in which they find the order cancelled
    and do nothing, so nothing is left failed. Returns their ids.
    """
    messages, order = await _lock_order(conn, public_id)
    if order is None:
        raise Refused(404, "not_found", f"Order {public_id} not found")
    if order["cancelled_at"] is not None:
        return []
    if any(m["destination"] == TAKE_PAYMENT and m["status"] == "pending" for m in messages):
        # It may be charging the card right now.
        raise Refused(409, "payment_in_progress",
                      f"Order {public_id} is still being charged; try again once its payment has gone through or failed")
    if order["warehouse_requested_at"] is not None:
        raise Refused(409, "with_warehouse",
                      f"The warehouse already has order {public_id}; refund it instead")

    await conn.execute(
        "UPDATE orders SET cancelled_at = now(), cancel_reason = 'cancelled_by_operator', updated_at = now()"
        " WHERE id = %s",
        (order["id"],),
    )
    await release_stock(conn, order)
    if order["payment_status"] == "paid":
        await _request_refund(conn, order)
    ids = [m["id"] for m in messages if m["status"] == "failed"]
    for mid in ids:
        await outbox.aretry(conn, mid)
    return ids


async def refund_order(conn: AsyncConnection, public_id: str) -> None:
    """Refund a paid order in full, in the caller's transaction, whatever stage it has
    reached: the refund_payment job gives the money back. Nothing else about the order
    changes; to stop it as well, cancel it (before the warehouse has it). Refunding a
    refunded order again does nothing."""
    _, order = await _lock_order(conn, public_id)
    if order is None:
        raise Refused(404, "not_found", f"Order {public_id} not found")
    if order["payment_status"] in ("refunding", "refunded"):
        return
    if order["payment_status"] != "paid":
        raise Refused(409, "not_paid", f"Order {public_id} has no payment to refund ({order['payment_status']})")
    await _request_refund(conn, order)


async def _request_refund(conn: AsyncConnection, order: dict[str, Any]) -> None:
    await conn.execute("UPDATE orders SET payment_status = 'refunding', updated_at = now() WHERE id = %s",
                       (order["id"],))
    await pgbaton.aemit(conn, "order.refund_requested", {"order_id": order["public_id"]},
                        destination=REFUND_PAYMENT, key=order["public_id"])


# ---------------------------------------------------------------- reading orders


def derive_order_status(cancelled: bool, completed: bool, job_statuses: list[str]) -> str:
    """needs_attention | cancelled | completed | processing. A failed job comes first:
    a refund that failed needs someone whether or not the order is done."""
    if "failed" in job_statuses:
        return "needs_attention"
    if cancelled:
        return "cancelled"
    if completed:
        return "completed"
    return "processing"


def job_applies(order: dict[str, Any], name: str) -> bool:
    """Whether the order has (or had) this job: every order has the first five."""
    if name == SEND_PAYMENT_DECLINED_EMAIL:
        return order["payment_status"] == "declined"
    if name == REFUND_PAYMENT:
        return order["payment_status"] in ("refunding", "refunded")
    return True


def job_status(order: dict[str, Any], name: str, message: dict[str, Any] | None) -> str:
    """pgbaton's status for the message (pending, delivered or failed). A missing
    message was delivered and later pruned. For a cancelled order, a job that found the
    order cancelled and did nothing is "skipped", and a declined payment "declined"."""
    if order["cancelled_at"] is not None and name in EFFECT_COLUMN:
        if name == TAKE_PAYMENT and order["payment_status"] == "declined":
            return "declined"
        if order[EFFECT_COLUMN[name]] is None and (message is None or message["status"] != "failed"):
            return "skipped"
    return "delivered" if message is None else message["status"]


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


def _job_view(order: dict[str, Any], name: str, m: dict[str, Any] | None) -> dict[str, Any]:
    status = job_status(order, name, m)
    if m is None:
        return {"id": None, "type": name, "status": status, "attempts": None,
                "nextAttemptAt": None, "lastError": None}
    return {
        "id": m["id"],
        "type": name,
        "status": status,
        "attempts": m["attempts"],
        "nextAttemptAt": _iso(m["next_attempt_at"]) if status == "pending" else None,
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
    jobs = [_job_view(order, name, messages.get(name)) for name in ALL_JOBS if job_applies(order, name)]
    return {
        "id": order["public_id"],
        "status": derive_order_status(order["cancelled_at"] is not None, order["completed_at"] is not None,
                                      [j["status"] for j in jobs]),
        "customerEmail": order["customer_email"],
        "currency": order["currency"],
        "totalCents": order["total_cents"],
        "items": [{"sku": i["sku"], "name": i["name"], "quantity": i["quantity"],
                   "unitPriceCents": i["unit_price_cents"]} for i in items],
        "stock": {"status": order["stock_status"], "error": order["stock_error"]},
        "payment": {"status": order["payment_status"], "method": order["payment_method"],
                    "paymentId": order["payment_id"], "error": order["payment_error"],
                    "refundId": order["refund_id"], "refundedAt": _iso(order["refunded_at"])},
        "emailMessageId": order["email_message_id"],
        "warehouseShipmentId": order["warehouse_shipment_id"],
        "billingInvoiceId": order["billing_invoice_id"],
        "jobs": jobs,
        "createdAt": _iso(order["created_at"]),
        "completedAt": _iso(order["completed_at"]),
        "cancelledAt": _iso(order["cancelled_at"]),
        "cancelReason": order["cancel_reason"],
    }


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None
