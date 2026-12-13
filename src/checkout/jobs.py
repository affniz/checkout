"""PgRelay job handlers for the four side effects of an order.

PgRelay delivers each job at least once and records the outcome itself, in its
own transaction, after the handler returns. So every handler is idempotent:
  - stock reservation is guarded by the order's stock_status and the
    stock_reservations primary key;
  - external calls send an Idempotency-Key derived from the order;
  - ids returned by providers are stored with plain idempotent UPDATEs.

Handlers raise RetryableJobError for transient failures (PgRelay retries with
backoff) and PermanentJobError when retrying cannot help (PgRelay dead-letters
the job). PgRelay treats any other exception as permanent, so transient database
errors are converted explicitly in `_transient_errors_are_retryable`.
"""

import asyncio
import functools
from collections.abc import Awaitable, Callable
from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pgrelay.errors import PermanentJobError, RetryableJobError
from pgrelay.worker.handlers import HandlerRegistry

from checkout.models import Order, OrderItem, Product, StockReservation
from checkout.orders import NOTIFY_WAREHOUSE, RESERVE_STOCK, SEND_CONFIRMATION_EMAIL, SYNC_BILLING
from checkout.services import ServiceClient

# Postgres errors worth retrying: serialization failure, deadlock, lock or statement timeout.
RETRYABLE_SQLSTATES = {"40001", "40P01", "55P03", "57014"}

Handler = Callable[[dict[str, Any]], Awaitable[dict[str, Any] | None]]


def _transient_errors_are_retryable(fn: Handler) -> Handler:
    @functools.wraps(fn)
    async def wrapper(payload: dict[str, Any]) -> dict[str, Any] | None:
        try:
            return await fn(payload)
        except (RetryableJobError, PermanentJobError):
            raise
        except (OperationalError, ConnectionError, OSError) as exc:
            raise RetryableJobError(f"database unavailable: {exc}") from exc
        except DBAPIError as exc:
            sqlstate = getattr(exc.orig, "sqlstate", None) or getattr(exc.orig, "pgcode", None)
            if exc.connection_invalidated or sqlstate in RETRYABLE_SQLSTATES:
                raise RetryableJobError(f"transient database error ({sqlstate}): {exc.orig}") from exc
            raise

    return wrapper


def build_registry(
    session_factory: async_sessionmaker[AsyncSession],
    services: ServiceClient,
    *,
    reservation_wait_seconds: float = 3.0,
) -> HandlerRegistry:
    registry = HandlerRegistry()

    async def reserve_stock(payload: dict[str, Any]) -> None:
        await reserve_stock_for_order(session_factory, payload["order_id"])

    async def send_confirmation_email(payload: dict[str, Any]) -> None:
        order, items = await wait_for_reservation(session_factory, payload["order_id"], reservation_wait_seconds)
        lines = [f"  {i.quantity} x {i.name} ({i.sku}) @ {money(i.unit_price_cents)}" for i in items]
        result = await services.send_email(
            {
                "to": order.customer_email,
                "subject": f"Order {order.public_id} confirmed",
                "text": "\n".join(["Thanks for your order!", "", *lines, "",
                                   f"Total: {money(order.total_cents)}", f"Order reference: {order.public_id}"]),
            },
            key=f"{order.public_id}:confirmation-email",
        )
        await _store(session_factory, order.id, email_message_id=result["messageId"])

    async def notify_warehouse(payload: dict[str, Any]) -> None:
        order, items = await wait_for_reservation(session_factory, payload["order_id"], reservation_wait_seconds)
        result = await services.create_shipment(
            {"orderRef": order.public_id, "items": [{"sku": i.sku, "quantity": i.quantity} for i in items]},
            key=f"{order.public_id}:warehouse-shipment",
        )
        await _store(session_factory, order.id, warehouse_shipment_id=result["shipmentId"])

    async def sync_billing(payload: dict[str, Any]) -> None:
        order, items = await wait_for_reservation(session_factory, payload["order_id"], reservation_wait_seconds)
        result = await services.create_invoice(
            {
                "externalRef": order.public_id,
                "customerEmail": order.customer_email,
                "currency": order.currency,
                "lines": [{"sku": i.sku, "description": i.name, "quantity": i.quantity,
                           "unitAmountCents": i.unit_price_cents} for i in items],
                "totalCents": order.total_cents,
            },
            key=f"{order.public_id}:billing-invoice",
        )
        await _store(session_factory, order.id, billing_invoice_id=result["invoiceId"])

    for name, fn in [
        (RESERVE_STOCK, reserve_stock),
        (SEND_CONFIRMATION_EMAIL, send_confirmation_email),
        (NOTIFY_WAREHOUSE, notify_warehouse),
        (SYNC_BILLING, sync_billing),
    ]:
        registry.register(name, _transient_errors_are_retryable(fn))
    return registry


async def reserve_stock_for_order(session_factory: async_sessionmaker[AsyncSession], order_id: str) -> None:
    """Reserve every line of the order, all or nothing. Safe to run more than once."""
    failure: str | None = None
    async with session_factory() as session, session.begin():
        order = await session.scalar(select(Order).where(Order.public_id == order_id).with_for_update())
        if order is None:
            raise PermanentJobError(f"order {order_id} not found")
        if order.stock_status == "reserved":
            return  # an earlier delivery of this job already reserved it

        items = (await session.scalars(select(OrderItem).where(OrderItem.order_id == order.id))).all()
        products = {
            p.id: p
            for p in (await session.scalars(
                select(Product).where(Product.id.in_([i.product_id for i in items]))
                .order_by(Product.id).with_for_update()
            )).all()
        }
        short = [i for i in items if products[i.product_id].stock_on_hand - products[i.product_id].stock_reserved
                 < i.quantity]
        if short:
            failure = ", ".join(
                f"{i.sku}: need {i.quantity}, "
                f"{products[i.product_id].stock_on_hand - products[i.product_id].stock_reserved} unreserved"
                for i in short
            )
            # Record the failure (committed) so the other jobs of this order stop
            # waiting and don't confirm, ship or bill it; then fail the job.
            order.stock_status, order.stock_error = "failed", f"insufficient stock ({failure})"
        else:
            for i in items:
                products[i.product_id].stock_reserved += i.quantity
            await session.execute(
                pg_insert(StockReservation)
                .values([{"order_id": order.id, "product_id": i.product_id, "quantity": i.quantity} for i in items])
                .on_conflict_do_nothing()
            )
            order.stock_status, order.stock_error = "reserved", None
        order.updated_at = func.now()  # type: ignore[assignment]
    if failure:
        raise PermanentJobError(f"insufficient stock to reserve ({failure})")


async def wait_for_reservation(
    session_factory: async_sessionmaker[AsyncSession], order_id: str, wait_seconds: float
) -> tuple[Order, list[OrderItem]]:
    """Return the order once its stock is reserved.

    Waits briefly in-process, which covers the usual case where reserve_stock
    is running at the same moment. Beyond that, the attempt is retried later.
    If the reservation failed and no reserve_stock job is pending or running
    (an operator may have replayed it), the job fails permanently: we never
    confirm, ship or bill an order whose stock was not reserved.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait_seconds
    while True:
        async with session_factory() as session:
            order = await session.scalar(select(Order).where(Order.public_id == order_id))
            if order is None:
                raise PermanentJobError(f"order {order_id} not found")
            if order.stock_status == "reserved":
                items = (await session.scalars(
                    select(OrderItem).where(OrderItem.order_id == order.id).order_by(OrderItem.sku)
                )).all()
                return order, list(items)
            reservation_active = await session.scalar(
                text("SELECT EXISTS (SELECT 1 FROM pgrelay_job WHERE dedupe_key = :order_id "
                     "AND name = :name AND status IN ('pending', 'leased'))"),
                {"order_id": order_id, "name": RESERVE_STOCK},
            )
        if not reservation_active:
            reason = order.stock_error or f"stock status is {order.stock_status}"
            raise PermanentJobError(f"stock was not reserved: {reason}")
        if loop.time() >= deadline:
            raise RetryableJobError("waiting for stock reservation")
        await asyncio.sleep(0.1)


async def _store(session_factory: async_sessionmaker[AsyncSession], order_pk: int, **values: str) -> None:
    async with session_factory() as session, session.begin():
        await session.execute(update(Order).where(Order.id == order_pk).values(**values, updated_at=func.now()))


def money(cents: int) -> str:
    return f"${cents / 100:,.2f}"
