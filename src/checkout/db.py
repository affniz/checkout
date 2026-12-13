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
    -- checkout); reserved: stock held; failed: could not reserve.
    stock_status          text        NOT NULL DEFAULT 'pending'
                                      CHECK (stock_status IN ('pending', 'reserved', 'failed')),
    stock_error           text,
    email_message_id      text,
    warehouse_shipment_id text,
    billing_invoice_id    text,
    -- Set when stock is reserved and the email, shipment and invoice all exist. Order
    -- status doesn't depend on outbox rows, which maintenance prunes once delivered.
    completed_at          timestamptz,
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

-- One row per (order, product) once reserved: the key makes reservation idempotent.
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
