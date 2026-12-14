# checkout

An order and checkout backend built on [pgbaton](https://github.com/affniz/pgbaton): a
transactional outbox, idempotency keys and scheduled jobs on PostgreSQL.

![The operations dashboard during a minute of simulated checkout traffic](docs/demo.gif)

The dashboard during a minute of simulated traffic: 5 orders a second, 12% of service
calls failing, and some cards declined. One email job is made to fail for good and is
retried from the dashboard. [Watch it in full quality (MP4)](docs/demo.mp4).
`docs/record-demo.js` records it again.

Placing an order writes the order **and** five outbox messages in one PostgreSQL
transaction. Each message goes to its own destination:

| Destination | What its handler does |
| --- | --- |
| `reserve_stock` | Reserves every line of the order, all or nothing |
| `take_payment` | Charges the customer's payment method through the (fake) payment provider, once the stock is reserved |
| `send_confirmation_email` | Sends the confirmation email, once the order is paid |
| `notify_warehouse` | Creates the shipment at the warehouse, once the order is paid. The units then come off stock on hand |
| `sync_billing` | Creates the invoice in the (fake) billing API, once the order is paid |

Either the order and all five messages are committed, or none of them are. Two more
jobs come later, queued in the transaction that calls for them:

| Destination | When | What its handler does |
| --- | --- | --- |
| `send_payment_declined_email` | The card is declined | Tells the customer the order is cancelled and nothing was charged. The same transaction cancels the order and releases its stock |
| `refund_payment` | An operator refunds or cancels a paid order | Refunds the payment in full | pgbaton's
dispatcher then delivers the messages, with retries. The `Idempotency-Key` header on
`POST /orders` is pgbaton's too, and so are the scheduled jobs that prune old data and
alert when orders need attention. A dashboard at `/dashboard` shows all of it live.

Stack: Python 3.11+, FastAPI, psycopg 3, pgbaton 0.2.0 and PostgreSQL 13+.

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
| `checkout worker` | pgbaton dispatcher and scheduler; SIGTERM finishes in-flight work, then exits |
| `checkout fake-services` | Fake payment, email, warehouse and billing APIs on `$FAKE_SERVICES_PORT` |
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
- Retries that leave exactly one payment and one invoice.
- A declined card: the order is cancelled, its stock released, and nothing is confirmed,
  shipped or billed.
- The payment API down for every attempt, then an operator's retry or cancel.
- The declined-card email, sent once.
- Refunds: of a completed order, retried without refunding twice, failing for good and
  retried by an operator, and from cancelling a paid order.
- Stock coming off on-hand when the warehouse takes the order.
- Orders placed before payments existed.
- Permanent failures, running out of attempts, and operator retries.
- Stock running out between checkout and reservation.
- Two workers that never deliver a message twice.
- An attempt left unfinished by a worker that died.
- Scheduled jobs, their alerts, and pruning.
- The API, admin auth and the dashboard.

## Operations dashboard

`/dashboard` refreshes every 2 seconds. It shows:
- Orders, money taken (net of refunds), and cancellations.
- The outbox backlog and how long the oldest due message has waited.
- Delivery attempts over time (succeeded, will retry, dead).
- Per-destination status (including jobs a cancelled order skipped), failure rate and
  p50/p95 run time.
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
| `POST /orders` | `{"customerEmail": "...", "paymentMethod": "pm_card_visa", "items": [{"sku": "MUG-001", "quantity": 2}]}` with an optional `Idempotency-Key` header (1–255 chars). Returns `201` with the order. Repeating the key with the same body returns `200` and the first response, unchanged; `GET /orders/{id}` has the current state. Repeating it with a different body returns `422`. A product that can't cover the order returns `409 insufficient_stock`, and that isn't remembered: the same key works once there's stock. |
| `GET /orders/{id}` | The order, its stock and payment status, the IDs from the external services, and each message's pgbaton status (`pending`, `delivered` or `failed`; for a cancelled order, `declined` for the payment and `skipped` for the jobs after it). `status` is `processing`, `completed`, `needs_attention` or `cancelled`, with `cancelReason` `payment_declined` or `cancelled_by_operator`. `payment.status` is `pending`, `paid`, `declined`, `failed`, `refunding` or `refunded`. The declined-card email and the refund appear in `jobs` for the orders that have them. |
| `GET /products` | Products with on-hand, reserved and available counts |
| `GET /health` | Database reachable |
| `GET /admin/jobs?status=dead` | Outbox messages (`dead`, `done`, `pending`) |
| `POST /admin/jobs/{id}/retry` | Give a failed message, and the order's other failed messages, a fresh round of attempts. Returns the ids retried. |
| `POST /admin/orders/{id}/cancel` | Cancel an order the warehouse hasn't been asked to ship: release its stock and, if it was paid, refund it. `409 with_warehouse` once the warehouse may have it (refund it instead), `409 payment_in_progress` while its payment is still being attempted. Cancelling twice is fine. Returns the order. |
| `POST /admin/orders/{id}/refund` | Refund a paid order in full, at any stage. The order itself carries on: this gives the money back, nothing else. `409 not_paid` if there's no payment; asking again does nothing. Returns `202` with the order. |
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
4. Calls `aemit_many()` with five envelopes, one per destination, keyed by the order
   id. pgbaton inserts them in the caller's transaction and never commits on its own.

If anything raises, the order, its messages and the key's claim all roll back.

**Delivery.** `checkout worker` runs a pgbaton `Dispatcher` with the five handlers.
It claims due messages with `FOR UPDATE SKIP LOCKED` and a lease, and keeps up to
`DISPATCHER_CONCURRENCY` sends (50) in flight, claiming more as slots free up. Handlers
run with no transaction open, and each outcome is recorded as soon as its send finishes,
so a slow send holds up nothing else:

| Handler | pgbaton does |
| --- | --- |
| returns | `delivered` |
| raises `PermanentFailure`, e.g. a 4xx from a service, or no stock | `failed` at once |
| raises anything else: timeouts, network errors, 5xx/408/429, still waiting for stock or payment | Retries after the next delay (5 s, 30 s, 2 min … ±20% by default), then `failed` after the last attempt |

A worker that dies loses its leases, and another worker retries those messages.

**Ordering without dependencies.** pgbaton has no "deliver B after A", so the handlers
wait for what they need: `take_payment` for the stock reservation, and the email,
warehouse and billing handlers for the payment. They poll for up to
`RESERVATION_WAIT_SECONDS`, which covers the step before running alongside them, and
are retried after that.
- If the reservation **failed**, the payment and everything after it fail permanently:
  no charge, confirmation, shipment or invoice for stock you don't have.
- If the payment API couldn't be reached on any attempt, the payment's `on_attempt`
  hook marks the order's payment failed, in the transaction that fails the message, and
  the jobs after it fail permanently too. The stock stays reserved for the customer.
- Retrying any of an order's failed messages retries all of them, and puts a failed
  reservation or payment back to pending. So you restock (or wait for the payment
  API), retry, and the order completes.

**Payment.** `take_payment` sends the order's total and the customer's payment method
(a provider token, never card data) with the `Idempotency-Key` `<order>:payment`, so the
customer is charged once however often the message is delivered. The outcomes:
- Paid: the payment id is stored, and the email, shipment and invoice go out.
- Declined (`402`): that's the customer's answer, not a fault. In one transaction the
  order is cancelled (`cancelReason: payment_declined`), its stock released, and
  `send_payment_declined_email` queued to tell the customer. The message counts as
  delivered, and the jobs still waiting find the order cancelled and do nothing, so
  nothing is left for an operator.

**Refunds.** `refund_payment` refunds the order's payment in full, with the
`Idempotency-Key` `<order>:refund`, so a retried refund is made once. The order's
payment goes `paid → refunding → refunded`. A refund that fails for good leaves it
`refunding` and the order `needs_attention`; retrying it from the dashboard tries again.
Money taken on the dashboard is net of refunds.

The fake provider declines `pm_card_declined` and `pm_card_insufficient_funds`, and
takes any other payment method.

**Stock.** An order's stock moves `pending → reserved → shipped`, or ends `released`:
- Checkout only checks availability. `reserve_stock` holds the units
  (`stock_reserved`).
- When the warehouse accepts the shipment, the units come off `stock_on_hand` and out
  of `stock_reserved`, in the transaction that stores the shipment id.
- When an order is cancelled, its held units are released, and quantities that were
  never reserved stop counting as promised.

An operator can cancel an order with `POST /admin/orders/{id}/cancel` until the
warehouse is asked to ship it. That releases its stock and, if it was paid, refunds it.
- Before calling the warehouse, `notify_warehouse` records that it's about to, under the
  order's row lock. So a cancel either comes first, and the warehouse is never asked, or
  sees the record and is refused: the warehouse may have the goods, so the order can
  only be refunded.
- A payment still being attempted can't be cancelled either: it might be charging the
  card at that moment.

Locks are taken in one order everywhere (an order's outbox messages, then the order,
then its products in id order), so cancels, retries and handlers can't deadlock.

**At-least-once, made safe.** pgbaton records the outcome after the handler returns.
A crash in between means the message is delivered again, so every handler is idempotent:
- The reservation checks the order's `stock_status` under a row lock.
- External calls send a stable `Idempotency-Key` (`<order>:payment`,
  `<order>:billing-invoice` and so on), which the services honour.
- Shipping and releasing stock check the order's `stock_status` under a row lock.
- The fake payment and billing APIs take the payment or create the invoice and then
  return 500 or hang. The retry gets the same result back, and the tests check there's
  exactly one payment and one invoice.

**Attempt history.** pgbaton keeps only the latest attempt count and error on a
message, so every attempt is also logged in `delivery_attempts`, which feeds the
dashboard's chart, failure rates and run times:
- A row is written when a send starts, which is how the dashboard shows deliveries in
  flight.
- pgbaton's `on_attempt` hook finishes the row with the outcome, error and run time, in
  the same transaction that records the message's outcome, so the two always agree.
- An attempt cut short by a worker that died is never reported by pgbaton; its row is
  closed when the message is claimed again.

**Order status** is read from the order itself, so pruning delivered messages doesn't
lose it:
- Any failed message, say a refund that failed for good → `needs_attention`.
- Cancelled → `cancelled`.
- Paid and shipped, with the email and invoice recorded → `completed` (a refunded order
  too: refunding gives the money back, and the goods have still shipped).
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
| `DISPATCHER_CONCURRENCY` | `50` | Most sends in flight per worker |
| `DISPATCHER_BATCH_SIZE` | `50` | Most messages claimed per query |
| `DISPATCHER_INTERVAL_SECONDS` | `0.25` | Poll interval when nothing is due |
| `DISPATCHER_LEASE_SECONDS` / `DISPATCHER_TIMEOUT_SECONDS` | `60` / `30` | The timeout must be shorter than the lease |
| `RETRY_DELAYS` | pgbaton's default | Seconds after each failed attempt, e.g. `1,3,10` (4 attempts) |
| `RETRY_JITTER` | `0.2` | ± fraction of each delay |
| `SCHEDULER_INTERVAL_SECONDS` | `15` | How often the scheduler checks for due jobs |
| `RESERVATION_WAIT_SECONDS` | `3` | How long dependent deliveries wait in-process for the reservation |
| `FAKE_FAILURE_RATE` / `FAKE_LATENCY_MS` | `0` / `0` | Fake services only |

Settings can also go in a `.env` file.

## Known limits and trade-offs

- **The later jobs poll for the step before them, and waiting costs an attempt.** In
  the normal case the step before runs alongside them and the wait is short. If the
  payment is being retried, the jobs after it use up attempts waiting, which show as
  failed attempts on the dashboard. With a short retry policy and a flaky service, a
  job can run out of attempts this way and need an operator's retry. pgbaton has no way
  to postpone a message without counting an attempt.
- **Refunds are full and operator-only.** There's no partial refund, and no
  customer-facing cancel or refund.
- **Cancelling doesn't recall what already went out.** A paid order can be cancelled
  before the warehouse has it, but if its confirmation email or invoice was sent in
  that window, nothing retracts them: there's no cancellation email or credit note.
- **Payment is taken after checkout, not during it.** `POST /orders` returns `201`
  before the card is charged. A client learns about a decline by reading the order
  (`GET /orders/{id}`), and the customer from the declined-card email. The payment is
  taken in full, not authorised and then captured at shipping.
- **Stock leaves on-hand when the warehouse accepts the shipment**, not when it's
  picked or shipped. Nothing models returns.
- **Local writes are idempotent, not exactly-once.** A handler's database work and
  pgbaton's "delivered" are separate commits.
- **This app adds an index to `pgbaton.outbox`** for failed messages, which the
  dashboard and the alert look up by order.
- **The external services are fakes.** `services.py` is the only place to change for
  real ones, as long as they accept an idempotency key and report a decline as `402`.
- **Upgrading an existing database:** `checkout migrate` adds the payment and refund
  columns. Orders placed before payments are marked `not_required` and complete without
  one, and the units of orders the warehouse already has come off stock on hand.
