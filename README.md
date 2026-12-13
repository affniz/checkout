# checkout

An order and checkout backend built on [pgbaton](https://github.com/affniz/pgbaton): a
transactional outbox, idempotency keys and scheduled jobs on PostgreSQL.

Placing an order writes the order **and** four outbox messages in one PostgreSQL
transaction. Each message goes to its own destination:

| Destination | What its handler does |
| --- | --- |
| `reserve_stock` | Reserves every line of the order, all or nothing |
| `send_confirmation_email` | Sends the confirmation email |
| `notify_warehouse` | Creates the shipment at the warehouse |
| `sync_billing` | Creates the invoice in the (fake) billing API |

Either the order and all four messages are committed, or none of them are. pgbaton
dispatchers then deliver the messages, with retries. The `Idempotency-Key` header on
`POST /orders` is pgbaton's too, and so are the scheduled jobs that prune old data and
alert when orders need attention. A dashboard at `/dashboard` shows all of it live.

Stack: Python 3.11+, FastAPI, psycopg 3, pgbaton 0.1.1 and PostgreSQL 13+.

## Run it

You need Python 3.11 or later and PostgreSQL. Docker is the quickest way to get PostgreSQL:

```bash
docker compose up -d
```

This starts PostgreSQL 16 on `localhost:5432` (user and password `postgres`) with
two databases: `checkout`, and `checkout_test` for the tests.

Install:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e '.[dev]'
```

Run the whole stack in one process. This starts the fake email, warehouse and
billing services, the API and a worker, after installing pgbaton's tables and this
app's, and seeding four products:

```bash
checkout dev
```

Open http://127.0.0.1:3000/dashboard. In a second terminal, generate traffic:

```bash
checkout simulate --rate 3 --duration 300
```

To see retries and dead jobs, let the fake services fail some calls and shorten
the retry schedule:

```bash
FAKE_FAILURE_RATE=0.15 RETRY_DELAYS=1,3,10 checkout dev
```

In production you run the pieces separately: `checkout migrate` once, then any
number of `checkout api` and `checkout worker` processes. Workers coordinate
through PostgreSQL alone (`FOR UPDATE SKIP LOCKED`), so you scale them by
starting more.

| Command | |
| --- | --- |
| `checkout migrate` | pgbaton's tables (`pgbaton.ainstall`), then this app's. Safe to run again |
| `checkout seed` | Sample products (idempotent) |
| `checkout api` | HTTP API and dashboard on `$PORT` |
| `checkout worker` | pgbaton dispatchers and scheduler; SIGTERM finishes in-flight work, then exits |
| `checkout fake-services` | Fake email, warehouse and billing APIs on `$FAKE_SERVICES_PORT` |
| `checkout dev` | All of the above in one process |
| `checkout simulate` | Checkout traffic against a running API |

## Tests

```bash
pytest
```

The suite runs against a real PostgreSQL database (`TEST_DATABASE_URL`, default
`postgresql://postgres:postgres@localhost:5432/checkout_test`). The tests wipe that
database. They run pgbaton's real dispatcher and scheduler, with the fake services
mounted in-process.

Covered:
- A failing outbox insert rolls back the whole order, including the idempotency key's claim.
- Idempotency keys: a repeat replays the first response byte for byte, concurrent
  repeats create one order, a reused key with a different body is refused, and a
  failed request isn't remembered.
- Validation.
- Overselling, both from orders that aren't reserved yet and from concurrent checkouts of the last unit.
- Retries that leave exactly one invoice.
- Permanent failures, running out of attempts, and operator retries.
- Stock running out between checkout and reservation.
- Two workers that never deliver a message twice.
- An attempt left unfinished by a worker that died.
- Scheduled jobs, their alerts, and pruning.
- The API, admin auth and the dashboard.

## Operations dashboard

`/dashboard` refreshes every 2 seconds. It shows:
- Orders and revenue.
- The outbox backlog and how long the oldest due message has waited.
- Delivery attempts over time (succeeded, will retry, dead).
- Per-destination status, failure rate and p50/p95 run time.
- Dead jobs (failed messages), each with a **Retry** button.
- Recent failures, latest orders and stock levels.
- Workers, from their heartbeats.
- Scheduled jobs from pgbaton's `jobs.ahealth()`, each with a **Run now** button.

The data comes from pgbaton's tables (`pgbaton.outbox`, `pgbaton.job_runs`,
`pgbaton.job_schedules`) plus this app's. It's also available as JSON at
`/admin/stats?window=15m|1h|24h`.

Set `ADMIN_TOKEN` to protect `/admin/*`. The dashboard then asks for the token.

## API

| | |
| --- | --- |
| `POST /orders` | `{"customerEmail": "...", "items": [{"sku": "MUG-001", "quantity": 2}]}` with an optional `Idempotency-Key` header (1–255 chars). Returns `201` with the order. Repeating the key with the same body returns `200` and the first response, unchanged; `GET /orders/{id}` has the current state. Repeating it with a different body returns `422`. A product that can't cover the order returns `409 insufficient_stock`, and that isn't remembered: the same key works once there's stock. |
| `GET /orders/{id}` | The order, its stock status, the IDs from the external services, and each message's pgbaton status (`pending`, `delivered` or `failed`). `status` is `processing`, `completed` or `needs_attention`. |
| `GET /products` | Products with on-hand, reserved and available counts |
| `GET /health` | Database reachable |
| `GET /admin/jobs?status=dead` | Outbox messages (`dead`, `done`, `pending`) |
| `POST /admin/jobs/{id}/retry` | Give a failed message a fresh round of attempts. Returns the ids retried. |
| `POST /admin/scheduled/{name}/run` | Run a scheduled job on the scheduler's next check |
| `POST /admin/products/{sku}/restock` | `{"quantity": 10}` |

Errors look like `{"error": {"code": "...", "message": "...", "details": ...}}`.

## How it works

**Checkout (one transaction).** `POST /orders` runs inside pgbaton's `aidempotent()`.
It claims the key with an `INSERT … ON CONFLICT DO NOTHING` in the same transaction
as the order. A concurrent repeat waits on that row until the first request commits,
then gets its stored response. Inside, `place_order`:
1. Locks the ordered products (`SELECT … FOR UPDATE`, in id order so concurrent
   checkouts can't deadlock).
2. Checks availability: on hand, minus reserved, minus quantities in orders whose
   reservation hasn't run yet. So two checkouts can't both take the last unit.
3. Inserts the order and its items.
4. Calls `aemit_many()` with four envelopes, one per destination, keyed by the order
   id. pgbaton inserts them in the caller's transaction and never commits on its own.

If anything raises, the order, its messages and the key's claim all roll back.

**Delivery.** `checkout worker` runs several pgbaton `Dispatcher`s (8 by default),
each with the four handlers. A dispatcher claims a batch of due messages with
`FOR UPDATE SKIP LOCKED` and a lease, calls the handlers with no transaction open,
then records every outcome:

| Handler | pgbaton does |
| --- | --- |
| returns | `delivered` |
| raises `PermanentFailure`, e.g. a 4xx from a service, or no stock | `failed` at once |
| raises anything else: timeouts, network errors, 5xx/408/429, still waiting for stock | Retries after the next delay (5 s, 30 s, 2 min … ±20% by default), then `failed` after the last attempt |

A dispatcher that dies loses its lease, and another one retries the message.

A dispatcher records its batch, and claims the next, only once every send in the
batch has finished, so one slow send holds up its whole batch. Several small-batch
dispatchers per worker keep deliveries flowing. In a test with 15% of service calls
failing, one dispatcher with batches of 50 fell behind at 5 orders/s, with a median
of 12 s from checkout to done. Eight dispatchers with batches of 10 kept up, with a
median of 0.3 s.

**Ordering without dependencies.** pgbaton has no "deliver B after A", so the email,
warehouse and billing handlers wait for the order's stock reservation. They poll for
up to `RESERVATION_WAIT_SECONDS`, which covers `reserve_stock` running alongside them,
and are retried after that. If the reservation **failed**, they fail permanently, so
no confirmation, shipment or invoice goes out for stock you don't have. Retrying any
of that order's messages retries the reservation too, and puts its quantities back
into promised stock. So you restock, retry, and the order completes.

**At-least-once, made safe.** pgbaton records the outcome after the handler returns.
A crash in between means the message is delivered again, so every handler is idempotent:
- The reservation checks the order's `stock_status` under a row lock.
- External calls send a stable `Idempotency-Key` (`<order>:billing-invoice` and so on),
  which the services honour.
- The fake billing API creates an invoice and then returns 500 or hangs. The retry
  gets the same invoice back, and the tests check there's exactly one.

**Attempt history.** pgbaton keeps only the latest attempt count and error on a
message, so each handler is wrapped to log every attempt in `delivery_attempts`. That
log feeds the dashboard's chart, failure rates and run times. An attempt left
unfinished by a worker that died is closed when its message is claimed again.

**Order status** is read from the order itself, so pruning delivered messages doesn't
lose it:
- Stock reserved and the email, shipment and invoice all recorded → `completed`.
- Otherwise, any failed message → `needs_attention`.
- Otherwise → `processing`.

**Scheduled jobs** run on pgbaton's `Scheduler` in every worker. Each run happens once
across all workers and is recorded in `pgbaton.job_runs`.

| Job | Every | |
| --- | --- | --- |
| `pgbaton_maintenance` | hour | Prunes delivered messages after 7 days, idempotency keys after 1 day, run records after 30 days |
| `prune_delivery_history` | hour | Attempt records after 7 days, workers not seen for a day |
| `orders_needing_attention` | 5 minutes | A warning while any order has a failed message. pgbaton alerts on the first warning after a success; the alert is logged, and `scheduled.log_alert` is where email or chat would go |

## Configuration (env)

| Variable | Default | |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5432/checkout` | Any libpq connection string |
| `DB_POOL_SIZE` | `30` | Connections per process |
| `PORT` | `3000` | API |
| `ADMIN_TOKEN` | unset | Protects `/admin/*` |
| `SERVICES_URL` | `http://127.0.0.1:4010` | Base URL of the email, warehouse and billing APIs |
| `HTTP_TIMEOUT_SECONDS` | `5` | Per external call |
| `DISPATCHERS` | `8` | pgbaton dispatchers per worker |
| `DISPATCHER_BATCH_SIZE` | `10` | Messages per claim |
| `DISPATCHER_INTERVAL_SECONDS` | `0.25` | Poll interval when nothing is due |
| `DISPATCHER_LEASE_SECONDS` / `DISPATCHER_TIMEOUT_SECONDS` | `60` / `30` | The timeout must be shorter than the lease |
| `RETRY_DELAYS` | pgbaton's default | Seconds after each failed attempt, e.g. `1,3,10` (4 attempts) |
| `RETRY_JITTER` | `0.2` | ± fraction of each delay |
| `SCHEDULER_INTERVAL_SECONDS` | `15` | How often the scheduler checks for due jobs |
| `RESERVATION_WAIT_SECONDS` | `3` | How long dependent deliveries wait in-process for the reservation |
| `FAKE_FAILURE_RATE` / `FAKE_LATENCY_MS` | `0` / `0` | Fake services only |

Settings can also go in a `.env` file.

## Known limits and trade-offs

- **The dependent deliveries poll for the reservation.** In the normal case the
  reservation runs alongside them and the wait is short. If `reserve_stock` is
  delayed, the others use up attempts waiting.
- **Local writes are idempotent, not exactly-once.** A handler's database work and
  pgbaton's "delivered" are separate commits.
- **The outbox can lag the order.** A message shows `pending` until its whole batch
  is recorded, even if its side effect is done. The order's status and the dashboard's
  job dots follow the order, which is updated first.
- **This app adds two indexes to `pgbaton.outbox`** (by `key`, and failed by `key`),
  because orders look their messages up by key.
- **The external services are fakes.** `services.py` is the only place to change for
  real ones, as long as they accept an idempotency key.
