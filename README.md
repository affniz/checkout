# checkout

An order and checkout backend built on [PgRelay](https://pypi.org/project/pgrelay/), a
PostgreSQL transactional outbox and job queue.

Placing an order writes the order **and** its four jobs in one PostgreSQL
transaction:

| Job | What it does |
| --- | --- |
| `reserve_stock` | Reserves every line of the order, all or nothing |
| `send_confirmation_email` | Sends the confirmation email |
| `notify_warehouse` | Creates the shipment at the warehouse |
| `sync_billing` | Creates the invoice in the (fake) billing API |

Either the order and all four jobs are committed, or none of them are. PgRelay
workers then run the jobs, with retries, backoff, leases and dead-lettering. A
dashboard at `/dashboard` shows all of it live.

Stack: Python 3.12+, FastAPI, SQLAlchemy 2 (async, asyncpg), PgRelay 0.1.2 and PostgreSQL.

## Run it

You need Python 3.12 or 3.13 and PostgreSQL. Docker is the quickest way to get PostgreSQL:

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
billing services, the API and a PgRelay worker, after running migrations and
seeding four products:

```bash
checkout dev
```

Open http://127.0.0.1:3000/dashboard. In a second terminal, generate traffic:

```bash
checkout simulate --rate 3 --duration 300
```

To see retries and dead jobs, let the fake services fail some calls:

```bash
FAKE_FAILURE_RATE=0.15 JOB_MAX_ATTEMPTS=3 checkout dev
```

In production you run the pieces separately: `checkout migrate` once, then any
number of `checkout api` and `checkout worker` processes. Workers coordinate
through PostgreSQL alone (`FOR UPDATE SKIP LOCKED`), so you scale them by
starting more.

| Command | |
| --- | --- |
| `checkout migrate` | PgRelay's migrations, then this app's tables |
| `checkout seed` | Sample products (idempotent) |
| `checkout api` | HTTP API and dashboard on `$PORT` |
| `checkout worker` | PgRelay worker for the `orders` queue; SIGTERM finishes in-flight jobs, then exits |
| `checkout fake-services` | Fake email, warehouse and billing APIs on `$FAKE_SERVICES_PORT` |
| `checkout dev` | All of the above in one process |
| `checkout simulate` | Checkout traffic against a running API |

## Tests

```bash
pytest
```

The suite runs against a real PostgreSQL database (`TEST_DATABASE_URL`, default
`postgresql+asyncpg://postgres:postgres@localhost:5432/checkout_test`). The
tests wipe that database. They run PgRelay's real worker, with the fake
services mounted in-process.

Covered:
- A failing job insert rolls back the whole order.
- Idempotency keys, including concurrent requests that share one key.
- Validation.
- Overselling, both from orders that aren't reserved yet and from concurrent checkouts of the last unit.
- Retries that leave exactly one invoice.
- Permanent failures.
- Dead-lettering and replay.
- Stock running out between checkout and reservation.
- Two workers that never run a job twice.
- The API, admin auth and the dashboard.

## Operations dashboard

`/dashboard` refreshes every 2 seconds. It shows:
- Orders and revenue.
- The job backlog and how long the oldest job has waited.
- Attempt outcomes over time (succeeded, will retry, dead).
- Per-job-type status, failure rate and p50/p95 run time.
- Dead jobs, each with a **Retry** button (a PgRelay replay).
- Recent failures, latest orders and stock levels.
- Workers, from PgRelay's heartbeats.

Everything is read from PgRelay's own tables (`pgrelay_job`, `pgrelay_attempt`,
`pgrelay_worker`) plus the order tables. The data behind it is also available
as JSON at `/admin/stats?window=15m|1h|24h`.

Set `ADMIN_TOKEN` to protect `/admin/*`. The dashboard then asks for the token.

## API

| | |
| --- | --- |
| `POST /orders` | `{"customerEmail": "...", "items": [{"sku": "MUG-001", "quantity": 2}]}` with an optional `Idempotency-Key` header (8–200 chars). Returns `201` with the order. Repeating the key with the same body returns `200` and the same order; repeating it with a different body returns `422`. A product that can't cover the order returns `409 insufficient_stock`. |
| `GET /orders/{id}` | The order, its stock status, the IDs from the external services, and each job's PgRelay status. `status` is `processing`, `completed` or `needs_attention`. |
| `GET /products` | Products with on-hand, reserved and available counts |
| `GET /health` | Database reachable |
| `GET /admin/jobs?status=dead` | Jobs in the `orders` queue |
| `POST /admin/jobs/{id}/retry` | Replay a dead job. Replaying twice returns the same new job. |
| `POST /admin/products/{sku}/restock` | `{"quantity": 10}` |

Errors look like `{"error": {"code": "...", "message": "...", "details": ...}}`.

## How it works

**Checkout (one transaction).** `place_order` locks the ordered products
(`SELECT … FOR UPDATE`, in id order so concurrent checkouts can't deadlock). It
then checks availability. Available means on hand, minus reserved, minus
quantities in orders whose reservation hasn't run yet, so two checkouts can't
both take the last unit. It then inserts the order and its items, and calls
PgRelay's `enqueue_handler(session=…)` four times **on the same session**.
PgRelay doesn't commit; the transaction commits once, at the end.

Each job carries:
- `idempotency_key = "<order>:<job>"`, so a job can never be enqueued twice for an order.
- `dedupe_key = <order id>`, which is how an order finds its jobs.
- A priority: `reserve_stock` runs ahead of the others.

**Workers.** `checkout worker` is PgRelay's `WorkerRunner` with this app's four
handlers registered. PgRelay claims jobs with `FOR UPDATE SKIP LOCKED`, holds a
lease and renews it with heartbeats, records every attempt in `pgrelay_attempt`,
and decides each job's outcome:

| Handler raises | PgRelay does |
| --- | --- |
| nothing | `succeeded` |
| `RetryableJobError`: timeouts, network errors, 5xx/408/429, serialization failures or deadlocks | Retries after exponential backoff with jitter, up to `JOB_MAX_ATTEMPTS`, then `dead_letter` |
| `PermanentJobError` or any other exception, e.g. a 4xx from a service | `dead_letter` at once |

A worker that dies loses its lease, and the job goes back to the queue.

**Ordering without job dependencies.** PgRelay has no "run B after A", so the
email, warehouse and billing handlers wait for the order's stock reservation.
They poll for up to `RESERVATION_WAIT_SECONDS`, which covers `reserve_stock`
running alongside them. After that they hand the attempt back as retryable. If
the reservation **failed**, they fail permanently, because stock was missing,
and no confirmation, shipment or invoice goes out for it. Restock and retry
the dead jobs from the dashboard, and the order completes.

**At-least-once, made safe.** PgRelay records a job's outcome in a separate
transaction after the handler returns. A crash in between means the handler runs
again, so every handler is idempotent:
- The reservation checks the order's `stock_status` under a row lock.
- External calls send a stable `Idempotency-Key` (`<order>:billing-invoice` and so on), which the services honour.
- The fake billing API creates an invoice and then returns 500 or hangs. The retry gets the same invoice back, and the tests check there's exactly one.

**Order status** is derived from the most recent PgRelay job of each type for
the order, so a replay supersedes the dead job it replaced:
- Any job dead or cancelled → `needs_attention`.
- All four succeeded → `completed`.
- Otherwise → `processing`.

## Configuration (env)

| Variable | Default | |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@localhost:5432/checkout` | Must be `postgresql+asyncpg://`. It is also used for PgRelay. |
| `PORT` | `3000` | API |
| `ADMIN_TOKEN` | unset | Protects `/admin/*` |
| `SERVICES_URL` | `http://127.0.0.1:4010` | Base URL of the email, warehouse and billing APIs |
| `HTTP_TIMEOUT_SECONDS` | `5` | Per external call |
| `QUEUE_NAME` | `orders` | PgRelay queue |
| `JOB_MAX_ATTEMPTS` | `8` | Before dead-lettering |
| `JOB_TIMEOUT_SECONDS` | `30` | PgRelay handler timeout |
| `WORKER_CONCURRENCY` | `8` | Jobs in flight per worker process |
| `WORKER_POLL_INTERVAL_SECONDS` | `0.25` | |
| `WORKER_LEASE_SECONDS` | `30` | |
| `RETRY_BASE_SECONDS` / `RETRY_MAX_SECONDS` | `1` / `300` | Backoff |
| `RESERVATION_WAIT_SECONDS` | `3` | How long dependent jobs wait in-process for the reservation |
| `FAKE_FAILURE_RATE` / `FAKE_LATENCY_MS` | `0` / `0` | Fake services only |

Settings can also go in a `.env` file.

## Known limits and trade-offs

- **The dependent jobs poll for the reservation.** In the normal case this is
  fast, but a long backlog of `reserve_stock` jobs means retries for the other
  three. A dependency-aware queue, or enqueuing the three from inside
  `reserve_stock`, would avoid it. Enqueuing from `reserve_stock` would also mean
  checkout no longer writes all four jobs atomically, which is the point of this
  design, so it isn't done.
- **Local writes are idempotent, not exactly-once.** A handler's database work
  and PgRelay's "succeeded" are separate commits.
- **Replaying a dead `reserve_stock` job.** An order whose reservation failed
  no longer counts as promised stock at checkout. If it's replayed, it competes
  for stock with newer orders. The reservation itself can never oversell.
- **`DATABASE_URL` can't contain percent-encoded characters.** PgRelay
  0.1.2's migrations pass the URL through a config parser that treats `%`
  specially. Use `host:port`, not a socket path, and a password that doesn't
  need encoding. `checkout migrate` fails with a clear message otherwise.
- **The external services are fakes.** `services.py` is the only place to
  change for real ones, as long as they accept an idempotency key.
