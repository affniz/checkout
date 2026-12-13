"""This app's tables. PgRelay owns its own (pgrelay_job, pgrelay_attempt, ...)."""

from datetime import datetime

from sqlalchemy import BigInteger, CheckConstraint, DateTime, ForeignKey, Index, Integer, Text, text
from sqlalchemy.orm import Mapped, mapped_column

from checkout.db import Base


class Product(Base):
    __tablename__ = "products"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    sku: Mapped[str] = mapped_column(Text, unique=True)
    name: Mapped[str] = mapped_column(Text)
    price_cents: Mapped[int] = mapped_column(Integer)
    stock_on_hand: Mapped[int] = mapped_column(Integer)
    stock_reserved: Mapped[int] = mapped_column(Integer, server_default=text("0"))

    __table_args__ = (
        CheckConstraint("price_cents >= 0", name="ck_products_price"),
        CheckConstraint("stock_on_hand >= 0", name="ck_products_on_hand"),
        CheckConstraint("stock_reserved >= 0 AND stock_reserved <= stock_on_hand", name="ck_products_reserved"),
    )


class Order(Base):
    __tablename__ = "orders"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    public_id: Mapped[str] = mapped_column(Text, unique=True)
    idempotency_key: Mapped[str | None] = mapped_column(Text, unique=True)
    request_hash: Mapped[str] = mapped_column(Text)
    customer_email: Mapped[str] = mapped_column(Text)
    total_cents: Mapped[int] = mapped_column(Integer)
    currency: Mapped[str] = mapped_column(Text, server_default=text("'USD'"))
    # pending: reserve_stock hasn't run yet (its quantities still count against
    # availability at checkout); reserved: stock held; failed: could not reserve.
    stock_status: Mapped[str] = mapped_column(Text, server_default=text("'pending'"))
    stock_error: Mapped[str | None] = mapped_column(Text)
    email_message_id: Mapped[str | None] = mapped_column(Text)
    warehouse_shipment_id: Mapped[str | None] = mapped_column(Text)
    billing_invoice_id: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("total_cents >= 0", name="ck_orders_total"),
        CheckConstraint("stock_status IN ('pending', 'reserved', 'failed')", name="ck_orders_stock_status"),
        Index("ix_orders_created_at", "created_at"),
        Index("ix_orders_stock_pending", "stock_status", postgresql_where=text("stock_status = 'pending'")),
    )


class OrderItem(Base):
    __tablename__ = "order_items"

    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id"), primary_key=True)
    product_id: Mapped[int] = mapped_column(ForeignKey("products.id"), primary_key=True, index=True)
    sku: Mapped[str] = mapped_column(Text)
    name: Mapped[str] = mapped_column(Text)
    quantity: Mapped[int] = mapped_column(Integer)
    unit_price_cents: Mapped[int] = mapped_column(Integer)

    __table_args__ = (CheckConstraint("quantity > 0", name="ck_order_items_quantity"),)


class StockReservation(Base):
    """One row per (order, product) once reserved; the key makes reservation idempotent."""

    __tablename__ = "stock_reservations"

    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id"), primary_key=True)
    product_id: Mapped[int] = mapped_column(ForeignKey("products.id"), primary_key=True)
    quantity: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))
