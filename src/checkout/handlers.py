"""Outbox handlers for the four side effects of an order.

pgbaton's Dispatcher claims due messages (FOR UPDATE SKIP LOCKED, with a lease), calls
the handler for each message's destination with no transaction open, and then records
the outcome:
  - the handler returns: the message is delivered;
  - it raises PermanentFailure: the message is failed at once;
  - it raises anything else: retried after the next delay of the retry policy, and
    failed after the last attempt.

Delivery is at least once (the outcome is recorded after the handler returns), so every
handler is idempotent:
  - stock reservation is guarded by the order's stock_status under a row lock, and by
    the stock_reservations primary key;
  - external calls send an Idempotency-Key derived from the order;
  - ids returned by providers are stored with plain idempotent UPDATEs.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from pgbaton import Dispatcher, Message, PermanentFailure, RetryPolicy
from psycopg_pool import AsyncConnectionPool

from checkout.orders import NOTIFY_WAREHOUSE, RESERVE_STOCK, SEND_CONFIRMATION_EMAIL, SYNC_BILLING
from checkout.services import ServiceClient

log = logging.getLogger("checkout.handlers")

Handler = Callable[[Message], Awaitable[None]]


class WaitingForReservation(Exception):
    """The order's stock isn't reserved yet. Retried."""


class HandlerTimeout(Exception):
    """The handler ran out of time. Retried."""


def build_dispatcher(
    pool: AsyncConnectionPool,
    services: ServiceClient,
    *,
    worker_id: str,
    retry: RetryPolicy,
    interval: float = 1.0,
    batch_size: int = 50,
    lease: float = 60.0,
    timeout: float = 30.0,
    reservation_wait_seconds: float = 3.0,
) -> Dispatcher:
    dispatcher = Dispatcher(pool, interval=interval, batch_size=batch_size, lease=lease,
                            timeout=timeout, retry=retry)
    # Our own timeout fires first, so a slow handler still gets its attempt recorded.
    handler_timeout = timeout * 0.9

    async def reserve_stock(message: Message) -> None:
        await reserve_stock_for_order(pool, message.payload["order_id"])

    async def send_confirmation_email(message: Message) -> None:
        order, items = await wait_for_reservation(pool, message.payload["order_id"], reservation_wait_seconds)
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
        order, items = await wait_for_reservation(pool, message.payload["order_id"], reservation_wait_seconds)
        result = await services.create_shipment(
            {"orderRef": order["public_id"],
             "items": [{"sku": i["sku"], "quantity": i["quantity"]} for i in items]},
            key=f"{order['public_id']}:warehouse-shipment",
        )
        await _store(pool, order["id"], "warehouse_shipment_id", result["shipmentId"])

    async def sync_billing(message: Message) -> None:
        order, items = await wait_for_reservation(pool, message.payload["order_id"], reservation_wait_seconds)
        result = await services.create_invoice(
            {
                "externalRef": order["public_id"],
                "customerEmail": order["customer_email"],
                "currency": order["currency"],
                "lines": [{"sku": i["sku"], "description": i["name"], "quantity": i["quantity"],
                           "unitAmountCents": i["unit_price_cents"]} for i in items],
                "totalCents": order["total_cents"],
            },
            key=f"{order['public_id']}:billing-invoice",
        )
        await _store(pool, order["id"], "billing_invoice_id", result["invoiceId"])

    for name, fn in [
        (RESERVE_STOCK, reserve_stock),
        (SEND_CONFIRMATION_EMAIL, send_confirmation_email),
        (NOTIFY_WAREHOUSE, notify_warehouse),
        (SYNC_BILLING, sync_billing),
    ]:
        dispatcher.add_handler(name, recorded(fn, pool, worker_id=worker_id, retry=retry,
                                              timeout=handler_timeout))
    return dispatcher


def recorded(fn: Handler, pool: AsyncConnectionPool, *, worker_id: str, retry: RetryPolicy,
             timeout: float) -> Handler:
    """Wrap a handler so every attempt is logged in delivery_attempts.

    The outcome is classified the way the Dispatcher will record it: PermanentFailure,
    or any failure on the last attempt, is "dead"; any other failure is "retry".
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
            cur = await conn.execute(
                "INSERT INTO delivery_attempts (message_id, destination, order_id, attempt, worker_id)"
                " VALUES (%s, %s, %s, %s, %s) RETURNING id",
                (message.id, message.destination, message.key, message.attempt, worker_id),
            )
            attempt_id = (await cur.fetchone())["id"]
        started = time.monotonic()
        outcome, error = "retry", "cancelled"
        try:
            scope = asyncio.timeout(timeout)
            try:
                async with scope:
                    await fn(message)
            except TimeoutError:
                if scope.expired():
                    raise HandlerTimeout(f"timed out after {timeout:g}s") from None
                raise
            outcome, error = "succeeded", None
        except PermanentFailure as exc:
            outcome, error = "dead", _describe(exc)
            raise
        except Exception as exc:
            outcome = "dead" if message.attempt >= retry.max_attempts else "retry"
            error = _describe(exc)
            raise
        finally:
            async with pool.connection() as conn:
                await conn.execute(
                    "UPDATE delivery_attempts SET finished_at = now(), outcome = %s, error = %s,"
                    " duration_ms = %s WHERE id = %s",
                    (outcome, error[:1000] if error else None, (time.monotonic() - started) * 1000, attempt_id),
                )

    handler.__name__ = getattr(fn, "__name__", "handler")
    return handler


async def reserve_stock_for_order(pool: AsyncConnectionPool, order_id: str) -> None:
    """Reserve every line of the order, all or nothing. Safe to run more than once."""
    failure: str | None = None
    async with pool.connection() as conn, conn.transaction():
        cur = await conn.execute("SELECT id, stock_status FROM orders WHERE public_id = %s FOR UPDATE",
                                 (order_id,))
        order = await cur.fetchone()
        if order is None:
            raise PermanentFailure(f"order {order_id} not found")
        if order["stock_status"] == "reserved":
            return  # an earlier delivery of this message already reserved it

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
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Return (order, items) once the order's stock is reserved.

    pgbaton has no "deliver B after A", and an order's four messages are usually claimed
    in the same batch, so this waits briefly in-process for reserve_stock to finish.
    Beyond that the attempt is retried later. If the reservation failed, this fails for
    good: we never confirm, ship or bill an order whose stock wasn't reserved.
    """
    deadline = time.monotonic() + wait_seconds
    while True:
        async with pool.connection() as conn:
            cur = await conn.execute("SELECT * FROM orders WHERE public_id = %s", (order_id,))
            order = await cur.fetchone()
            if order is None:
                raise PermanentFailure(f"order {order_id} not found")
            if order["stock_status"] == "reserved":
                cur = await conn.execute(
                    "SELECT sku, name, quantity, unit_price_cents FROM order_items WHERE order_id = %s ORDER BY sku",
                    (order["id"],),
                )
                return order, await cur.fetchall()
        if order["stock_status"] == "failed":
            raise PermanentFailure(f"stock was not reserved: {order['stock_error']}")
        if time.monotonic() >= deadline:
            raise WaitingForReservation("waiting for the stock reservation")
        await asyncio.sleep(0.1)


async def _store(pool: AsyncConnectionPool, order_pk: int, column: str, value: str) -> None:
    """Store a provider's id, and mark the order completed once everything is done."""
    assert column in ("email_message_id", "warehouse_shipment_id", "billing_invoice_id")
    async with pool.connection() as conn, conn.transaction():
        await conn.execute(f"UPDATE orders SET {column} = %s, updated_at = now() WHERE id = %s", (value, order_pk))
        await conn.execute(
            "UPDATE orders SET completed_at = now() WHERE id = %s AND completed_at IS NULL"
            " AND stock_status = 'reserved' AND email_message_id IS NOT NULL"
            " AND warehouse_shipment_id IS NOT NULL AND billing_invoice_id IS NOT NULL",
            (order_pk,),
        )


def money(cents: int) -> str:
    return f"${cents / 100:,.2f}"


def _describe(exc: BaseException) -> str:
    text = str(exc)
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__
