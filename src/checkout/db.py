"""Connection pool and schema: pgbaton's tables plus this app's."""

from dataclasses import dataclass

import pgbaton
from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from checkout.config import Settings

# This app's tables. pgbaton keeps its own in the "pgbaton" schema (outbox,
# idempotency_keys, job_schedules, job_runs), installed by pgbaton.ainstall().
SCHEMA = """
CREATE TABLE IF NOT EXISTS products (
    id             integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku            text    NOT NULL UNIQUE,
    name           text    NOT NULL,
    price_cents    integer NOT NULL CHECK (price_cents >= 0),
    stock_on_hand  integer NOT NULL CHECK (stock_on_hand >= 0),
    stock_reserved integer NOT NULL DEFAULT 0
                   CHECK (stock_reserved >= 0 AND stock_reserved <= stock_on_hand)
);

CREATE TABLE IF NOT EXISTS orders (
    id                    bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    public_id             text        NOT NULL UNIQUE,
    customer_email        text        NOT NULL,
    total_cents           integer     NOT NULL CHECK (total_cents >= 0),
    currency              text        NOT NULL DEFAULT 'USD',
    -- pending: not reserved yet (its quantities still count against availability at
    -- checkout); reserved: stock held; failed: could not reserve; shipped: handed to the
    -- warehouse, so off stock on hand; released: the order was cancelled.
    stock_status          text        NOT NULL DEFAULT 'pending',
    stock_error           text,
    -- The customer's payment method: a token from the payment provider, never card data.
    payment_method        text,
    -- pending: not charged yet; paid; declined (the order is cancelled); failed: the
    -- payment API couldn't be reached in time; refunding: a refund is on its way;
    -- refunded; not_required: placed before payments.
    payment_status        text        NOT NULL DEFAULT 'pending',
    payment_id            text,
    payment_error         text,
    refund_id             text,
    refunded_at           timestamptz,
    email_message_id      text,
    -- The "payment declined" email, for an order whose card was declined.
    decline_email_id      text,
    -- Set before the warehouse is first asked for a shipment. From then on the
    -- warehouse may have the order, so it can no longer be cancelled, only refunded.
    warehouse_requested_at timestamptz,
    warehouse_shipment_id text,
    billing_invoice_id    text,
    -- Set when the order is paid and shipped and the email and invoice exist. Order
    -- status doesn't depend on outbox rows, which maintenance prunes once delivered.
    completed_at          timestamptz,
    cancelled_at          timestamptz,
    cancel_reason         text,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_created_at_idx ON orders (created_at);
CREATE INDEX IF NOT EXISTS orders_stock_pending_idx ON orders (id) WHERE stock_status = 'pending';

CREATE TABLE IF NOT EXISTS order_items (
    order_id         bigint  NOT NULL REFERENCES orders (id),
    product_id       integer NOT NULL REFERENCES products (id),
    sku              text    NOT NULL,
    name             text    NOT NULL,
    quantity         integer NOT NULL CHECK (quantity > 0),
    unit_price_cents integer NOT NULL CHECK (unit_price_cents >= 0),
    PRIMARY KEY (order_id, product_id)
);
CREATE INDEX IF NOT EXISTS order_items_product_idx ON order_items (product_id);

-- Stock held for an order: one row per (order, product) from reservation until the
-- order ships (its units come off stock on hand) or is cancelled (they're released).
CREATE TABLE IF NOT EXISTS stock_reservations (
    order_id   bigint      NOT NULL REFERENCES orders (id),
    product_id integer     NOT NULL REFERENCES products (id),
    quantity   integer     NOT NULL CHECK (quantity > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, product_id)
);

-- Every delivery attempt of an outbox message, for the dashboard. pgbaton keeps only
-- the latest attempt count and error on the message itself.
CREATE TABLE IF NOT EXISTS delivery_attempts (
    id          bigint           GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id  bigint           NOT NULL,  -- pgbaton.outbox.id; no FK, delivered rows are pruned
    destination text             NOT NULL,
    order_id    text,
    attempt     integer          NOT NULL,
    worker_id   text             NOT NULL,
    started_at  timestamptz      NOT NULL DEFAULT now(),
    finished_at timestamptz,
    -- retry: failed, will be retried; dead: failed and the message is now failed.
    outcome     text             CHECK (outcome IN ('succeeded', 'retry', 'dead')),
    error       text,
    duration_ms double precision
);
CREATE INDEX IF NOT EXISTS delivery_attempts_finished_idx ON delivery_attempts (finished_at);
CREATE INDEX IF NOT EXISTS delivery_attempts_running_idx
    ON delivery_attempts (message_id) WHERE finished_at IS NULL;

CREATE TABLE IF NOT EXISTS workers (
    id         text        PRIMARY KEY,
    hostname   text        NOT NULL,
    pid        integer     NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    last_seen  timestamptz NOT NULL DEFAULT now()
);

-- Databases created before payments: add the new columns. Orders placed before then
-- need no payment, and the warehouse already has the units of any order it got a
-- shipment for, so those come off stock on hand.
ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_method text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_status text;
UPDATE orders SET payment_status = 'not_required' WHERE payment_status IS NULL;
ALTER TABLE orders ALTER COLUMN payment_status SET DEFAULT 'pending',
                   ALTER COLUMN payment_status SET NOT NULL;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_id text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_error text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS cancelled_at timestamptz;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS cancel_reason text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS refund_id text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS refunded_at timestamptz;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS decline_email_id text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS warehouse_requested_at timestamptz;
UPDATE orders SET warehouse_requested_at = updated_at
 WHERE warehouse_shipment_id IS NOT NULL AND warehouse_requested_at IS NULL;
ALTER TABLE orders DROP CONSTRAINT IF EXISTS orders_stock_status_check;
ALTER TABLE orders ADD CONSTRAINT orders_stock_status_check
    CHECK (stock_status IN ('pending', 'reserved', 'failed', 'shipped', 'released'));
ALTER TABLE orders DROP CONSTRAINT IF EXISTS orders_payment_status_check;
ALTER TABLE orders ADD CONSTRAINT orders_payment_status_check
    CHECK (payment_status IN ('pending', 'paid', 'declined', 'failed', 'refunding', 'refunded', 'not_required'));
WITH shipped AS (
    UPDATE orders SET stock_status = 'shipped'
     WHERE stock_status = 'reserved' AND warehouse_shipment_id IS NOT NULL RETURNING id
), units AS (
    DELETE FROM stock_reservations r USING shipped s WHERE r.order_id = s.id
    RETURNING r.product_id, r.quantity
)
UPDATE products p SET stock_on_hand = p.stock_on_hand - u.qty, stock_reserved = p.stock_reserved - u.qty
  FROM (SELECT product_id, sum(quantity) AS qty FROM units GROUP BY product_id) u
 WHERE p.id = u.product_id;

-- Orders find their messages by outbox key (the order id), which pgbaton indexes. Add a
-- small index for failed messages, which the dashboard and the alert look for. (Before
-- pgbaton 0.2.0 this app indexed the key itself.)
DROP INDEX IF EXISTS pgbaton.checkout_outbox_key_idx;
CREATE INDEX IF NOT EXISTS checkout_outbox_failed_idx ON pgbaton.outbox (key) WHERE status = 'failed';
"""


@dataclass
class Runtime:
    """What the API and the worker share: settings and the connection pool."""

    settings: Settings
    pool: AsyncConnectionPool

    @classmethod
    def create(cls, settings: Settings) -> "Runtime":
        return cls(settings, create_pool(settings))

    async def open(self) -> None:
        await self.pool.open(wait=True)

    async def close(self) -> None:
        await self.pool.close()


def create_pool(settings: Settings) -> AsyncConnectionPool:
    # Connections are not autocommit: pool.connection() commits on a clean exit and rolls
    # back on an exception, which pgbaton's dispatcher and scheduler rely on.
    return AsyncConnectionPool(
        settings.database_url,
        min_size=2,
        max_size=settings.db_pool_size,
        open=False,
        kwargs={"row_factory": dict_row},
        check=AsyncConnectionPool.check_connection,
    )


async def install_schema(conn: AsyncConnection) -> None:
    """Install or upgrade pgbaton's tables, then create this app's. Safe to run again."""
    await pgbaton.ainstall(conn)
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(hashtext('checkout:schema'))")
        await conn.execute(SCHEMA)
