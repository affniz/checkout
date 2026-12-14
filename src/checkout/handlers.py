"""Outbox handlers for the five side effects of an order.

pgbaton's Dispatcher claims due messages (FOR UPDATE SKIP LOCKED, with a lease) and keeps
up to `concurrency` sends in flight. It calls the handler for each message's destination
with no transaction open, and records each outcome as soon as its send finishes:
  - the handler returns: the message is delivered;
  - it raises PermanentFailure: the message is failed at once;
  - it raises anything else: retried after the next delay of the retry policy, and
    failed after the last attempt.

The jobs run in order without pgbaton knowing about it: take_payment waits for the
stock to be reserved, and the email, warehouse and billing jobs wait for the payment.
A declined payment cancels the order, releases its stock and queues an email telling
the customer; the jobs still waiting then find the order cancelled and return without
doing anything. A refund is its own job, queued when an operator refunds or cancels a
paid order.

Delivery is at least once (the outcome is recorded after the handler returns), so every
handler is idempotent:
  - stock reservation is guarded by the order's stock_status under a row lock, and by
    the stock_reservations primary key;
  - external calls send an Idempotency-Key derived from the order, so a payment is
    taken, and refunded, once however often it's retried;
  - ids returned by providers are stored with plain idempotent UPDATEs.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

import pgbaton
from pgbaton import Attempt, Dispatcher, Message, PermanentFailure, RetryPolicy
from pgbaton.outbox import AttemptHook
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from checkout.orders import (
    NOTIFY_WAREHOUSE,
    REFUND_PAYMENT,
    RESERVE_STOCK,
    SEND_CONFIRMATION_EMAIL,
    SEND_PAYMENT_DECLINED_EMAIL,
    SYNC_BILLING,
    TAKE_PAYMENT,
    release_stock,
)
from checkout.services import PaymentDeclined, ServiceClient

log = logging.getLogger("checkout.handlers")

Handler = Callable[[Message], Awaitable[None]]


class WaitingForReservation(Exception):
    """The order's stock isn't reserved yet. Retried."""


class WaitingForPayment(Exception):
    """The order isn't paid yet. Retried."""


def build_dispatcher(
    pool: AsyncConnectionPool,
    services: ServiceClient,
    *,
    worker_id: str,
    retry: RetryPolicy,
    concurrency: int = 50,
    batch_size: int = 50,
    interval: float = 1.0,
    lease: float = 60.0,
    timeout: float = 30.0,
    reservation_wait_seconds: float = 3.0,
) -> Dispatcher:
    dispatcher = Dispatcher(pool, concurrency=concurrency, batch_size=batch_size, interval=interval,
                            lease=lease, timeout=timeout, retry=retry, on_attempt=attempt_logger(worker_id))

    async def reserve_stock(message: Message) -> None:
        await reserve_stock_for_order(pool, message.payload["order_id"])

    async def take_payment(message: Message) -> None:
        order = await wait_for_reservation(pool, message.payload["order_id"], reservation_wait_seconds)
        if order is None or order["payment_status"] != "pending":
            return  # cancelled, or an earlier delivery already took the payment (or was declined)
        try:
            result = await services.take_payment(
                {"orderRef": order["public_id"], "amountCents": order["total_cents"],
                 "currency": order["currency"], "paymentMethod": order["payment_method"]},
                key=f"{order['public_id']}:payment",
            )
        except PaymentDeclined as exc:
            # The customer's card said no: not something a retry or an operator can fix.
            await decline_payment(pool, order["public_id"], f"{exc.code}: {exc}")
            log.info("order %s cancelled: payment declined (%s)", order["public_id"], exc.code)
            return
        async with pool.connection() as conn:
            await conn.execute(
                "UPDATE orders SET payment_status = 'paid', payment_id = %s, payment_error = NULL, updated_at = now()"
                " WHERE id = %s AND payment_status = 'pending'",
                (result["paymentId"], order["id"]),
            )

    async def send_confirmation_email(message: Message) -> None:
        if (paid := await wait_for_payment(pool, message.payload["order_id"], reservation_wait_seconds)) is None:
            return
        order, items = paid
        lines = [f"  {i['quantity']} x {i['name']} ({i['sku']}) @ {money(i['unit_price_cents'])}" for i in items]
        result = await services.send_email(
            {
                "to": order["customer_email"],
                "subject": f"Order {order['public_id']} confirmed",
                "text": "\n".join(["Thanks for your order!", "", *lines, "",
                                   f"Total: {money(order['total_cents'])}",
                                   f"Order reference: {order['public_id']}"]),
            },
            key=f"{order['public_id']}:confirmation-email",
        )
        await _store(pool, order["id"], "email_message_id", result["messageId"])

    async def notify_warehouse(message: Message) -> None:
        if (paid := await wait_for_payment(pool, message.payload["order_id"], reservation_wait_seconds)) is None:
            return
        order, items = paid
        if not await hand_to_warehouse(pool, order["id"]):
            return  # cancelled just now
        result = await services.create_shipment(
            {"orderRef": order["public_id"],
             "items": [{"sku": i["sku"], "quantity": i["quantity"]} for i in items]},
            key=f"{order['public_id']}:warehouse-shipment",
        )
        # The warehouse has the order now: its units come off stock on hand.
        await _store(pool, order["id"], "warehouse_shipment_id", result["shipmentId"], ship=True)

    async def sync_billing(message: Message) -> None:
        if (paid := await wait_for_payment(pool, message.payload["order_id"], reservation_wait_seconds)) is None:
            return
        order, items = paid
        result = await services.create_invoice(
            {
                "externalRef": order["public_id"],
                "customerEmail": order["customer_email"],
                "currency": order["currency"],
                "lines": [{"sku": i["sku"], "description": i["name"], "quantity": i["quantity"],
                           "unitAmountCents": i["unit_price_cents"]} for i in items],
                "totalCents": order["total_cents"],
                "paymentId": order["payment_id"],
            },
            key=f"{order['public_id']}:billing-invoice",
        )
        await _store(pool, order["id"], "billing_invoice_id", result["invoiceId"])

    async def send_payment_declined_email(message: Message) -> None:
        order = await _read_order(pool, message.payload["order_id"])
        result = await services.send_email(
            {
                "to": order["customer_email"],
                "subject": f"Payment declined for order {order['public_id']}",
                "text": "\n".join([
                    "We couldn't take payment for your order, so it has been cancelled.",
                    "Nothing was charged.", "",
                    f"Order reference: {order['public_id']}",
                    f"Total: {money(order['total_cents'])}", "",
                    "Your bank or card issuer can tell you why the payment was declined.",
                    "You're welcome to place the order again with another payment method.",
                ]),
            },
            key=f"{order['public_id']}:payment-declined-email",
        )
        async with pool.connection() as conn:
            await conn.execute("UPDATE orders SET decline_email_id = %s WHERE id = %s",
                               (result["messageId"], order["id"]))

    async def refund_payment(message: Message) -> None:
        order = await _read_order(pool, message.payload["order_id"])
        if order["payment_status"] == "refunded":
            return  # an earlier delivery already refunded it
        if order["payment_status"] != "refunding" or not order["payment_id"]:
            raise PermanentFailure(f"order {order['public_id']} has no refund to make ({order['payment_status']})")
        result = await services.refund_payment(
            {"paymentId": order["payment_id"], "amountCents": order["total_cents"], "currency": order["currency"]},
            key=f"{order['public_id']}:refund",
        )
        async with pool.connection() as conn:
            await conn.execute(
                "UPDATE orders SET payment_status = 'refunded', refund_id = %s, refunded_at = now(), updated_at = now()"
                " WHERE id = %s AND payment_status = 'refunding'",
                (result["refundId"], order["id"]),
            )
        log.info("order %s refunded (%s)", order["public_id"], result["refundId"])

    for name, fn in [
        (RESERVE_STOCK, reserve_stock),
        (TAKE_PAYMENT, take_payment),
        (SEND_CONFIRMATION_EMAIL, send_confirmation_email),
        (NOTIFY_WAREHOUSE, notify_warehouse),
        (SYNC_BILLING, sync_billing),
        (SEND_PAYMENT_DECLINED_EMAIL, send_payment_declined_email),
        (REFUND_PAYMENT, refund_payment),
    ]:
        dispatcher.add_handler(name, mark_started(fn, pool, worker_id=worker_id))
    return dispatcher


def mark_started(fn: Handler, pool: AsyncConnectionPool, *, worker_id: str) -> Handler:
    """Wrap a handler so each attempt gets a delivery_attempts row when it starts.

    pgbaton reports an attempt only once it has finished (on_attempt, below), so this
    row is what shows a delivery in flight, and one cut short by a worker that died.
    """

    async def handler(message: Message) -> None:
        async with pool.connection() as conn:
            # An earlier attempt left unfinished means its worker stopped mid-attempt: its
            # lease lapsed, which is why this message was claimed again.
            await conn.execute(
                "UPDATE delivery_attempts SET finished_at = now(), outcome = 'retry',"
                " error = 'lease expired: the worker stopped during the attempt'"
                " WHERE message_id = %s AND finished_at IS NULL",
                (message.id,),
            )
            await conn.execute(
                "INSERT INTO delivery_attempts (message_id, destination, order_id, attempt, worker_id)"
                " VALUES (%s, %s, %s, %s, %s)",
                (message.id, message.destination, message.key, message.attempt, worker_id),
            )
        await fn(message)

    handler.__name__ = getattr(fn, "__name__", "handler")
    return handler


# pgbaton's status for the message after an attempt -> the attempt's outcome.
OUTCOMES = {"delivered": "succeeded", "pending": "retry", "failed": "dead"}


def attempt_logger(worker_id: str) -> AttemptHook:
    """pgbaton's on_attempt hook: finish the attempt's row. It runs in the transaction
    that records the message's outcome, so the two commit together."""

    async def on_attempt(conn: AsyncConnection, attempt: Attempt) -> None:
        m = attempt.message
        values = {"outcome": OUTCOMES[attempt.status], "error": attempt.error,
                  "duration_ms": attempt.duration * 1000, "message_id": m.id, "attempt": m.attempt}
        cur = await conn.execute(
            "UPDATE delivery_attempts SET finished_at = now(), outcome = %(outcome)s, error = %(error)s,"
            " duration_ms = %(duration_ms)s"
            " WHERE message_id = %(message_id)s AND attempt = %(attempt)s AND finished_at IS NULL",
            values,
        )
        if cur.rowcount == 0:  # the start row wasn't written (say, the database blipped)
            await conn.execute(
                "INSERT INTO delivery_attempts (message_id, destination, order_id, attempt, worker_id,"
                " started_at, finished_at, outcome, error, duration_ms)"
                " VALUES (%(message_id)s, %(destination)s, %(order_id)s, %(attempt)s, %(worker_id)s,"
                " %(started_at)s, now(), %(outcome)s, %(error)s, %(duration_ms)s)",
                {**values, "destination": m.destination, "order_id": m.key, "worker_id": worker_id,
                 "started_at": attempt.started_at},
            )
        if m.destination == TAKE_PAYMENT and attempt.status == "failed":
            # Out of attempts (or failed for good): tell the jobs waiting for the payment,
            # in the same transaction that fails the message.
            await conn.execute(
                "UPDATE orders SET payment_status = 'failed', payment_error = %s, updated_at = now()"
                " WHERE public_id = %s AND payment_status = 'pending'",
                (attempt.error, m.key),
            )

    return on_attempt


async def reserve_stock_for_order(pool: AsyncConnectionPool, order_id: str) -> None:
    """Reserve every line of the order, all or nothing. Safe to run more than once."""
    failure: str | None = None
    async with pool.connection() as conn, conn.transaction():
        cur = await conn.execute("SELECT id, stock_status FROM orders WHERE public_id = %s FOR UPDATE",
                                 (order_id,))
        order = await cur.fetchone()
        if order is None:
            raise PermanentFailure(f"order {order_id} not found")
        if order["stock_status"] in ("reserved", "shipped", "released"):
            return  # an earlier delivery already reserved it, or the order was cancelled

        cur = await conn.execute(
            "SELECT oi.product_id, oi.sku, oi.quantity, p.stock_on_hand - p.stock_reserved AS unreserved"
            "  FROM order_items oi JOIN products p ON p.id = oi.product_id"
            " WHERE oi.order_id = %s ORDER BY oi.product_id FOR UPDATE OF p",
            (order["id"],),
        )
        items = await cur.fetchall()
        short = [i for i in items if i["unreserved"] < i["quantity"]]
        if short:
            failure = ", ".join(f"{i['sku']}: need {i['quantity']}, {i['unreserved']} unreserved" for i in short)
            # Record the failure (committed) so the order's other deliveries stop waiting
            # and don't confirm, ship or bill it; then fail this message.
            await conn.execute(
                "UPDATE orders SET stock_status = 'failed', stock_error = %s, updated_at = now() WHERE id = %s",
                (f"insufficient stock ({failure})", order["id"]),
            )
        else:
            async with conn.cursor() as c:
                await c.executemany(
                    "UPDATE products SET stock_reserved = stock_reserved + %s WHERE id = %s",
                    [(i["quantity"], i["product_id"]) for i in items],
                )
                await c.executemany(
                    "INSERT INTO stock_reservations (order_id, product_id, quantity) VALUES (%s, %s, %s)"
                    " ON CONFLICT DO NOTHING",
                    [(order["id"], i["product_id"], i["quantity"]) for i in items],
                )
            await conn.execute(
                "UPDATE orders SET stock_status = 'reserved', stock_error = NULL, updated_at = now() WHERE id = %s",
                (order["id"],),
            )
    if failure:
        raise PermanentFailure(f"insufficient stock to reserve ({failure})")


async def wait_for_reservation(
    pool: AsyncConnectionPool, order_id: str, wait_seconds: float
) -> dict[str, Any] | None:
    """The order, once its stock is reserved; None if it was cancelled.

    pgbaton has no "deliver B after A", and an order's messages are usually claimed
    together, so this waits briefly in-process for reserve_stock to finish. Beyond that
    the attempt is retried later. If the reservation failed, this fails for good: we
    never charge for stock we don't have.
    """
    deadline = time.monotonic() + wait_seconds
    while True:
        order = await _read_order(pool, order_id)
        if order["cancelled_at"] is not None:
            return None
        if order["stock_status"] in ("reserved", "shipped"):
            return order
        if order["stock_status"] == "failed":
            raise PermanentFailure(f"stock was not reserved: {order['stock_error']}")
        if time.monotonic() >= deadline:
            raise WaitingForReservation("waiting for the stock reservation")
        await asyncio.sleep(0.1)


async def wait_for_payment(
    pool: AsyncConnectionPool, order_id: str, wait_seconds: float
) -> tuple[dict[str, Any], list[dict[str, Any]]] | None:
    """(order, items) once the order is paid; None if it was cancelled. Waits like
    wait_for_reservation, and fails for good if the stock or the payment did: we never
    confirm, ship or bill an order that isn't paid."""
    deadline = time.monotonic() + wait_seconds
    while True:
        order = await _read_order(pool, order_id)
        if order["cancelled_at"] is not None:
            return None
        # Orders placed before payments existed need only their stock. A refund doesn't
        # stop an order: the payment was taken.
        legacy = order["payment_status"] == "not_required" and order["stock_status"] in ("reserved", "shipped")
        if order["payment_status"] in ("paid", "refunding", "refunded") or legacy:
            async with pool.connection() as conn:
                cur = await conn.execute(
                    "SELECT sku, name, quantity, unit_price_cents FROM order_items WHERE order_id = %s ORDER BY sku",
                    (order["id"],),
                )
                return order, await cur.fetchall()
        if order["stock_status"] == "failed":
            raise PermanentFailure(f"stock was not reserved: {order['stock_error']}")
        if order["payment_status"] == "failed":
            raise PermanentFailure(f"payment was not taken: {order['payment_error']}")
        if time.monotonic() >= deadline:
            raise WaitingForPayment("waiting for the payment")
        await asyncio.sleep(0.1)


async def _read_order(pool: AsyncConnectionPool, order_id: str) -> dict[str, Any]:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM orders WHERE public_id = %s", (order_id,))
        order = await cur.fetchone()
    if order is None:
        raise PermanentFailure(f"order {order_id} not found")
    return order


async def hand_to_warehouse(pool: AsyncConnectionPool, order_pk: int) -> bool:
    """Record that the warehouse is about to be asked for the order's shipment, unless
    the order was cancelled. Under the order's row lock, so a cancel either comes first
    (and this returns False) or sees this and is refused: the warehouse may have it."""
    async with pool.connection() as conn, conn.transaction():
        cur = await conn.execute(
            "SELECT cancelled_at FROM orders WHERE id = %s FOR UPDATE", (order_pk,))
        if (await cur.fetchone())["cancelled_at"] is not None:
            return False
        await conn.execute(
            "UPDATE orders SET warehouse_requested_at = coalesce(warehouse_requested_at, now()) WHERE id = %s",
            (order_pk,))
    return True


async def decline_payment(pool: AsyncConnectionPool, order_id: str, reason: str) -> None:
    """Record a declined payment: cancel the order, release its stock, and queue the
    email that tells the customer, all in one transaction."""
    async with pool.connection() as conn, conn.transaction():
        cur = await conn.execute("SELECT * FROM orders WHERE public_id = %s FOR UPDATE", (order_id,))
        order = await cur.fetchone()
        if order is None or order["cancelled_at"] is not None:
            return
        await conn.execute(
            "UPDATE orders SET payment_status = 'declined', payment_error = %s, cancelled_at = now(),"
            " cancel_reason = 'payment_declined', updated_at = now() WHERE id = %s",
            (reason, order["id"]),
        )
        await release_stock(conn, order)
        await pgbaton.aemit(conn, "order.payment_declined", {"order_id": order_id},
                            destination=SEND_PAYMENT_DECLINED_EMAIL, key=order_id)


async def _store(pool: AsyncConnectionPool, order_pk: int, column: str, value: str, *, ship: bool = False) -> None:
    """Store a provider's id, and mark the order completed once everything is done. With
    ship=True, the order's reserved units also come off stock on hand."""
    assert column in ("email_message_id", "warehouse_shipment_id", "billing_invoice_id")
    async with pool.connection() as conn, conn.transaction():
        cur = await conn.execute("SELECT stock_status FROM orders WHERE id = %s FOR UPDATE", (order_pk,))
        order = await cur.fetchone()
        if ship and order["stock_status"] == "reserved":
            cur = await conn.execute(
                "DELETE FROM stock_reservations WHERE order_id = %s RETURNING product_id, quantity", (order_pk,)
            )
            held = sorted((r["product_id"], r["quantity"]) for r in await cur.fetchall())
            async with conn.cursor() as c:
                await c.executemany(
                    "UPDATE products SET stock_on_hand = stock_on_hand - %s, stock_reserved = stock_reserved - %s"
                    " WHERE id = %s",
                    [(qty, qty, product_id) for product_id, qty in held],
                )
            await conn.execute("UPDATE orders SET stock_status = 'shipped' WHERE id = %s", (order_pk,))
        await conn.execute(f"UPDATE orders SET {column} = %s, updated_at = now() WHERE id = %s", (value, order_pk))
        await conn.execute(
            "UPDATE orders SET completed_at = now() WHERE id = %s AND completed_at IS NULL"
            " AND stock_status = 'shipped' AND payment_status IN ('paid', 'refunding', 'refunded', 'not_required')"
            " AND email_message_id IS NOT NULL AND warehouse_shipment_id IS NOT NULL"
            " AND billing_invoice_id IS NOT NULL",
            (order_pk,),
        )


def money(cents: int) -> str:
    return f"${cents / 100:,.2f}"

