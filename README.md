# checkout-backend

Order and checkout backend. Placing an order writes the order **and** its follow-up jobs in one database transaction (a transactional outbox). A worker then runs those jobs reliably:

| Job | What it does | Waits for |
|---|---|---|
| `reserve_stock` | Atomically reserves stock for every line, all-or-nothing | — |
| `send_confirmation_email` | Sends the confirmation through the (fake) email provider | `reserve_stock` |
| `notify_warehouse` | Creates a shipment in the (fake) warehouse API | `reserve_stock` |
| `sync_billing` | Creates an invoice in the (fake) billing API | `reserve_stock` |

It runs on Node ≥ 22.5 with no npm dependencies. It uses the built-in `node:sqlite` module (still marked experimental in Node 22, so the scripts silence its warning) and `node:http`.

## Run it

```bash
npm start          # fake services + API + worker in one process, seeds sample products
npm test           # 22 tests (node:test)
```

Or run each part as its own process; all of them share one SQLite file:

```bash
npm run seed
npm run fake-services                          # :4010
npm run api                                    # :3000
npm run worker                                 # start as many as you like
FAKE_FAILURE_RATE=0.3 npm run fake-services    # 30% of calls fail in nasty ways
```

```bash
curl -X POST localhost:3000/orders \
  -H 'content-type: application/json' -H 'idempotency-key: cart-7f3a9c21' \
  -d '{"customerEmail":"ada@example.com","items":[{"sku":"MUG-001","quantity":2}]}'
curl localhost:3000/orders/ord_…      # status + per-job state, attempts, last error
```

## Operations dashboard

Open **http://localhost:3000/dashboard**. It refreshes every 2 s and covers the last 15 min, hour or 24 h. It shows:

- **Dead jobs and orders needing attention.** Each dead job has a **Retry** button.
- **Headline figures:** orders, completed orders and time to complete, backlog, oldest waiting job (queue lag), attempt failure rate, active workers and expired leases.
- **Job attempts over time:** succeeded, retried and dead, with a hover or keyboard tooltip and a table view.
- **Each job type:** status split, failure rate, and p50/p95 run time.
- **Recent failed attempts** with their error messages.
- **Latest orders** with the state of each of their jobs.
- **Stock committed** against stock on hand.
- **Throughput per worker.**

Data comes from `GET /admin/stats` (`src/stats.js`). That endpoint reads a `job_attempts` log, which gets one row per attempt, written in the same transaction as the job's state change.

To see the dashboard in action, put the system under load:

```bash
FAKE_FAILURE_RATE=0.15 npm start
npm run simulate -- --rate 2 --duration 300   # in a second terminal
```

Set `ADMIN_TOKEN` to lock `/admin/*` (stats, retry, restock) behind `Authorization: Bearer <token>`. The dashboard asks for the token. **Without `ADMIN_TOKEN`, anyone who can reach the API can retry jobs and restock products.**

## API

| Method & path | |
|---|---|
| `POST /orders` | `201` on create. Sending the same `Idempotency-Key` again returns `200` and the original order; the same key with a different body returns `422`. Errors: `400` validation, `409` insufficient stock, `415`, `422` unknown SKU |
| `GET /orders/:id` | Order, items, invoice and shipment ids, and the state of each job |
| `GET /products` | Catalogue with on-hand, reserved and available stock |
| `GET /dashboard` | Operations dashboard |
| `GET /admin/stats?window=15m\|1h\|24h` | Everything the dashboard shows, as JSON |
| `GET /admin/jobs?status=dead` | Jobs that need an operator |
| `POST /admin/jobs/:id/retry` | Re-queue a dead job (and the jobs cancelled because of it) |
| `POST /admin/products/:sku/restock` | `{"quantity": n}` |

## How it works

**Checkout (`src/orders.js`)**: in one `BEGIN IMMEDIATE` transaction it validates the request, prices it from the catalogue, checks availability, and inserts the order, its items and the 4 jobs. Either all of it commits or none of it does. A test forces the 4th job insert to fail and asserts that nothing was written.

The availability check subtracts stock already reserved **and** stock claimed by orders whose `reserve_stock` hasn't run yet. Without that second part, a burst of checkouts could all see the same free stock and oversell (the first version of this code did exactly that under load). Because the check runs under the write lock, concurrent checkouts can't both take the last unit.

**Queue (`src/jobs/queue.js`)**:
- **Claiming**: one `UPDATE … WHERE id = (SELECT …) RETURNING *` statement, so a job can never be claimed by two workers, even across processes. A claimable job is one that is due, or whose lease has expired, and whose dependency is `done`.
- **Leases**: each claim gets a unique lease token. If a worker crashes, its jobs are picked up again once the lease expires. A worker that lost its lease can't complete the job or apply its effects.
- **Retries**: exponential backoff with jitter (default base 1 s, cap 5 min, 8 attempts). `Retry-After` is honoured.
- **Error classes**: timeouts, network errors, `408`, `429` and `5xx` are retried. Other `4xx` responses and "insufficient stock" fail immediately.
- **Dead jobs**: a job that fails permanently is marked `dead`, its dependents are `cancelled`, and the order becomes `needs_attention`. When every job is `done`, the order becomes `completed`.

**Exactly-once effects on top of at-least-once delivery (`src/jobs/handlers.js`)**: a worker can die after doing the work but before recording it, so jobs may run more than once.
- **External calls** send a stable `Idempotency-Key` (for example `ord_…:billing-invoice`), so a retry gets back the original invoice instead of a second one.
- **Local writes** (stock reservation, saving invoice and shipment ids) are returned as `apply(db)` and committed in the *same transaction* that marks the job done.

**Fake services (`src/fake-services.js`)**: email, warehouse and billing endpoints that honour idempotency keys. They can fail in four ways:
- `error_before` (503)
- `error_after` (does the work, then returns 500)
- `timeout` (does the work, then hangs)
- `reject` (400)

Failures happen randomly (`FAKE_FAILURE_RATE`) or can be queued with `POST /_faults`. Inspect their state with `GET /_state`.

## Configuration (env)

`PORT`, `DB_PATH`, `ADMIN_TOKEN`, `SERVICES_URL`, `FAKE_SERVICES_PORT`, `FAKE_FAILURE_RATE`, `FAKE_LATENCY_MS`, `HTTP_TIMEOUT_MS`, `WORKER_CONCURRENCY`, `WORKER_POLL_MS`, `WORKER_LEASE_MS`, `JOB_MAX_ATTEMPTS`, `JOB_BACKOFF_BASE_MS`, `JOB_BACKOFF_MAX_MS`. Defaults are in `src/config.js`.

## Known limits / next steps

- **SQLite has one writer**, which suits a single host. On Postgres the same design maps to `SELECT … FOR UPDATE SKIP LOCKED`.
- **No compensation when a reservation fails** (for example, stock shrank after checkout). The order becomes `needs_attention` and an operator restocks and retries. A real shop would also email the customer or cancel the order.
- **Leases are not extended while a job runs**, so `WORKER_LEASE_MS` must stay well above `HTTP_TIMEOUT_MS`.
- **Order status is derived from jobs**: there is no payment step, cancellation or fulfilment lifecycle.
- **Completed jobs and the `job_attempts` log are kept forever**: there is no retention or cleanup. The 24 h dashboard view reads every attempt in the window, so prune old attempts if volume grows.
