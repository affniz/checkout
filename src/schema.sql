-- All timestamps are epoch milliseconds (INTEGER).

CREATE TABLE IF NOT EXISTS products (
  id              INTEGER PRIMARY KEY,
  sku             TEXT    NOT NULL UNIQUE,
  name            TEXT    NOT NULL,
  price_cents     INTEGER NOT NULL CHECK (price_cents >= 0),
  stock_on_hand   INTEGER NOT NULL CHECK (stock_on_hand >= 0),
  stock_reserved  INTEGER NOT NULL DEFAULT 0 CHECK (stock_reserved >= 0),
  CHECK (stock_reserved <= stock_on_hand)
);

CREATE TABLE IF NOT EXISTS orders (
  id                     INTEGER PRIMARY KEY,
  public_id              TEXT    NOT NULL UNIQUE,
  idempotency_key        TEXT    UNIQUE,
  request_hash           TEXT    NOT NULL,
  customer_email         TEXT    NOT NULL,
  -- placed: side effects still running; completed: all jobs done;
  -- needs_attention: at least one job is dead (operator action required)
  status                 TEXT    NOT NULL DEFAULT 'placed'
                         CHECK (status IN ('placed', 'completed', 'needs_attention')),
  total_cents            INTEGER NOT NULL CHECK (total_cents >= 0),
  currency               TEXT    NOT NULL DEFAULT 'USD',
  billing_invoice_id     TEXT,
  warehouse_shipment_id  TEXT,
  created_at             INTEGER NOT NULL,
  updated_at             INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS order_items (
  order_id          INTEGER NOT NULL REFERENCES orders(id),
  product_id        INTEGER NOT NULL REFERENCES products(id),
  sku               TEXT    NOT NULL,
  name              TEXT    NOT NULL,
  quantity          INTEGER NOT NULL CHECK (quantity > 0),
  unit_price_cents  INTEGER NOT NULL CHECK (unit_price_cents >= 0),
  PRIMARY KEY (order_id, product_id)
);

CREATE INDEX IF NOT EXISTS order_items_product ON order_items (product_id);

-- One row per (order, product) once stock has been reserved. The primary key
-- makes the reservation idempotent even if the job is delivered twice.
CREATE TABLE IF NOT EXISTS stock_reservations (
  order_id    INTEGER NOT NULL REFERENCES orders(id),
  product_id  INTEGER NOT NULL REFERENCES products(id),
  quantity    INTEGER NOT NULL CHECK (quantity > 0),
  created_at  INTEGER NOT NULL,
  PRIMARY KEY (order_id, product_id)
);

-- The outbox / job queue. Rows are inserted in the same transaction as the
-- order, so an order can never exist without its jobs (or vice versa).
CREATE TABLE IF NOT EXISTS jobs (
  id                 INTEGER PRIMARY KEY,
  order_id           INTEGER NOT NULL REFERENCES orders(id),
  type               TEXT    NOT NULL,
  payload            TEXT    NOT NULL DEFAULT '{}',
  status             TEXT    NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'running', 'done', 'dead', 'cancelled')),
  depends_on_job_id  INTEGER REFERENCES jobs(id),
  attempts           INTEGER NOT NULL DEFAULT 0,
  max_attempts       INTEGER NOT NULL DEFAULT 8 CHECK (max_attempts > 0),
  run_at             INTEGER NOT NULL,
  locked_by          TEXT,     -- lease token of the worker currently running it
  locked_until       INTEGER,  -- lease expiry; an expired lease can be re-claimed
  last_error         TEXT,
  created_at         INTEGER NOT NULL,
  updated_at         INTEGER NOT NULL,
  completed_at       INTEGER,
  UNIQUE (order_id, type)
);

CREATE INDEX IF NOT EXISTS jobs_claimable ON jobs (status, run_at);
CREATE INDEX IF NOT EXISTS jobs_lease ON jobs (status, locked_until);
CREATE INDEX IF NOT EXISTS jobs_depends_on ON jobs (depends_on_job_id);

-- One row per finished attempt (the jobs table only keeps the latest state).
-- Written in the same transaction as the job's state change; feeds the dashboard.
CREATE TABLE IF NOT EXISTS job_attempts (
  id           INTEGER PRIMARY KEY,
  job_id       INTEGER NOT NULL REFERENCES jobs(id),
  order_id     INTEGER NOT NULL REFERENCES orders(id),
  type         TEXT    NOT NULL,
  worker_id    TEXT    NOT NULL,
  attempt      INTEGER NOT NULL,
  started_at   INTEGER NOT NULL,
  finished_at  INTEGER NOT NULL,
  outcome      TEXT    NOT NULL CHECK (outcome IN ('succeeded', 'retry', 'dead')),
  error        TEXT
);

CREATE INDEX IF NOT EXISTS job_attempts_finished ON job_attempts (finished_at);
CREATE INDEX IF NOT EXISTS orders_created ON orders (created_at);
