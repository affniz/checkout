import { test, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { placeOrder, getOrder } from '../src/orders.js';
import { claimNext, computeBackoff, retryDeadJob } from '../src/jobs/queue.js';
import { setup, order } from './helpers.js';

let t;
beforeEach(async () => (t = await setup()));
afterEach(() => t.teardown());

const jobsByType = (o) => Object.fromEntries(getOrder(t.db, o.id).jobs.map((j) => [j.type, j]));

test('runs all four side effects and completes the order', async () => {
  const { order: placed } = placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 2 }, { sku: 'POSTER-001', quantity: 1 }]));
  await t.makeWorker().runUntilIdle();

  const o = getOrder(t.db, placed.id);
  assert.equal(o.status, 'completed');
  assert.ok(o.jobs.every((j) => j.status === 'done' && j.attempts === 1), JSON.stringify(o.jobs));

  // Stock reserved
  assert.equal(t.product('MUG-001').stock_reserved, 2);
  assert.equal(t.product('POSTER-001').stock_reserved, 1);
  // Email sent
  assert.equal(t.fake.state.emails.length, 1);
  assert.equal(t.fake.state.emails[0].to, 'ada@example.com');
  assert.match(t.fake.state.emails[0].text, /Total: \$33\.00/);
  // Warehouse notified, shipment id stored
  assert.equal(t.fake.state.shipments.length, 1);
  assert.deepEqual(t.fake.state.shipments[0].items, [{ sku: 'MUG-001', quantity: 2 }, { sku: 'POSTER-001', quantity: 1 }]);
  assert.equal(o.warehouseShipmentId, t.fake.state.shipments[0].shipmentId);
  // Billing synced, invoice id stored
  assert.equal(t.fake.state.invoices.length, 1);
  assert.equal(t.fake.state.invoices[0].totalCents, 3300);
  assert.equal(o.billingInvoiceId, t.fake.state.invoices[0].invoiceId);
});

test('transient billing failures are retried with backoff and never double-bill', async () => {
  const { order: placed } = placeOrder(t.db, order([{ sku: 'TEE-001', quantity: 1 }]));
  // 1st try: 503 before processing. 2nd: invoice created, then 500.
  // 3rd: invoice created, then the response hangs past the client timeout.
  t.fake.injectFault('billing', 'error_before');
  t.fake.injectFault('billing', 'error_after');
  t.fake.injectFault('billing', 'timeout');

  await t.makeWorker().runUntilIdle();

  const o = getOrder(t.db, placed.id);
  const billing = jobsByType(o).sync_billing;
  assert.equal(o.status, 'completed');
  assert.equal(billing.status, 'done');
  assert.equal(billing.attempts, 4);
  assert.equal(t.fake.state.requests.filter((r) => r.path === '/billing/invoices').length, 4);
  assert.equal(t.fake.state.invoices.length, 1, 'idempotency key must prevent a duplicate invoice');
  assert.equal(o.billingInvoiceId, t.fake.state.invoices[0].invoiceId);
});

test('a permanent (4xx) failure kills the job without retrying', async () => {
  const { order: placed } = placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }]));
  t.fake.injectFault('email', 'reject');
  await t.makeWorker().runUntilIdle();

  const o = getOrder(t.db, placed.id);
  const email = jobsByType(o).send_confirmation_email;
  assert.equal(email.status, 'dead');
  assert.equal(email.attempts, 1);
  assert.match(email.lastError, /PermanentError: POST \/email\/messages responded 400/);
  assert.equal(o.status, 'needs_attention');
  // Sibling jobs are unaffected
  assert.equal(jobsByType(o).sync_billing.status, 'done');
  assert.equal(jobsByType(o).notify_warehouse.status, 'done');
});

test('a job that keeps failing goes dead after max attempts, and can be retried by an operator', async () => {
  const { order: placed } = placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }]), { maxAttempts: 3 });
  t.fake.injectFault('warehouse', 'error_before', 3);
  await t.makeWorker().runUntilIdle();

  let warehouse = jobsByType(placed).notify_warehouse;
  assert.equal(warehouse.status, 'dead');
  assert.equal(warehouse.attempts, 3);
  assert.equal(getOrder(t.db, placed.id).status, 'needs_attention');

  retryDeadJob(t.db, warehouse.id, Date.now());
  await t.makeWorker().runUntilIdle();
  warehouse = jobsByType(placed).notify_warehouse;
  assert.equal(warehouse.status, 'done');
  assert.equal(getOrder(t.db, placed.id).status, 'completed');
});

test('stock gone by reservation time: one order reserves, the other is not confirmed, shipped or billed', async () => {
  t.db.prepare(`UPDATE products SET stock_on_hand = 2 WHERE sku = 'LAMP-001'`).run();
  const a = placeOrder(t.db, order([{ sku: 'LAMP-001', quantity: 1 }], 'a@example.com')).order;
  const b = placeOrder(t.db, order([{ sku: 'LAMP-001', quantity: 1 }], 'b@example.com')).order;
  // Inventory correction before the worker runs: only one lamp actually exists.
  t.db.prepare(`UPDATE products SET stock_on_hand = 1 WHERE sku = 'LAMP-001'`).run();
  await t.makeWorker().runUntilIdle();

  assert.equal(t.product('LAMP-001').stock_reserved, 1);
  const statuses = [getOrder(t.db, a.id), getOrder(t.db, b.id)].map((o) => o.status).sort();
  assert.deepEqual(statuses, ['completed', 'needs_attention']);

  const loser = [a, b].find((o) => getOrder(t.db, o.id).status === 'needs_attention');
  const jobs = jobsByType(loser);
  assert.equal(jobs.reserve_stock.status, 'dead');
  assert.match(jobs.reserve_stock.lastError, /insufficient stock to reserve 1 × LAMP-001/);
  for (const type of ['send_confirmation_email', 'notify_warehouse', 'sync_billing']) {
    assert.equal(jobs[type].status, 'cancelled', type);
  }
  assert.equal(t.fake.state.emails.length, 1);
  assert.equal(t.fake.state.shipments.length, 1);
  assert.equal(t.fake.state.invoices.length, 1);

  // Restock and retry: the reservation runs, then the cancelled jobs run.
  t.db.prepare(`UPDATE products SET stock_on_hand = stock_on_hand + 1 WHERE sku = 'LAMP-001'`).run();
  retryDeadJob(t.db, jobs.reserve_stock.id, Date.now());
  await t.makeWorker().runUntilIdle();
  assert.equal(getOrder(t.db, loser.id).status, 'completed');
  assert.equal(t.product('LAMP-001').stock_reserved, 2);
  assert.equal(t.fake.state.emails.length, 2);
  assert.equal(t.fake.state.shipments.length, 2);
  assert.equal(t.fake.state.invoices.length, 2);
});

test('stock reservation is all-or-nothing across lines', async () => {
  const { order: placed } = placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 3 }, { sku: 'POSTER-001', quantity: 5 }]));
  t.db.prepare(`UPDATE products SET stock_on_hand = 4 WHERE sku = 'POSTER-001'`).run(); // stock shrank after checkout
  await t.makeWorker().runUntilIdle();

  assert.equal(jobsByType(placed).reserve_stock.status, 'dead');
  assert.equal(t.product('MUG-001').stock_reserved, 0, 'the MUG reservation must be rolled back');
  assert.equal(t.db.prepare('SELECT COUNT(*) AS n FROM stock_reservations').get().n, 0);
});

test('a job held by a crashed worker is picked up again after its lease expires', async () => {
  const { order: placed } = placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }]));
  // A worker claims the reserve job with a 1 ms lease, then "crashes".
  const stolen = claimNext(t.db, { workerId: 'crashed-worker', leaseMs: 1, now: Date.now() });
  assert.equal(stolen.type, 'reserve_stock');
  await new Promise((r) => setTimeout(r, 5));

  await t.makeWorker().runUntilIdle();
  const reserve = jobsByType(placed).reserve_stock;
  assert.equal(reserve.status, 'done');
  assert.equal(reserve.attempts, 2);
  assert.equal(t.product('MUG-001').stock_reserved, 1);
  assert.equal(getOrder(t.db, placed.id).status, 'completed');
});

test('a worker whose lease was lost cannot complete the job or re-apply its effects', async () => {
  placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }]));
  const slow = claimNext(t.db, { workerId: 'slow', leaseMs: 1, now: Date.now() });
  await new Promise((r) => setTimeout(r, 5));
  await t.makeWorker().runUntilIdle(); // takes over and reserves the stock

  const { completeJob } = await import('../src/jobs/queue.js');
  assert.throws(
    () => completeJob(t.db, slow, { now: Date.now(), apply: () => t.db.exec(`UPDATE products SET stock_reserved = 99`) }),
    /lease on job \d+ was lost/,
  );
  assert.equal(t.product('MUG-001').stock_reserved, 1);
});

test('many orders with several concurrent workers: every job runs exactly once', async () => {
  const placed = [];
  for (let i = 0; i < 20; i++) placed.push(placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }], `c${i}@example.com`)).order);
  const workers = [t.makeWorker({ workerId: 'w1' }), t.makeWorker({ workerId: 'w2' }), t.makeWorker({ workerId: 'w3' })];
  await Promise.all(workers.map((w) => w.runUntilIdle()));

  assert.ok(placed.every((o) => getOrder(t.db, o.id).status === 'completed'));
  assert.equal(t.product('MUG-001').stock_reserved, 20);
  assert.equal(t.fake.state.emails.length, 20);
  assert.equal(t.fake.state.shipments.length, 20);
  assert.equal(t.fake.state.invoices.length, 20);
  assert.equal(t.db.prepare(`SELECT MAX(attempts) AS m FROM jobs`).get().m, 1);
});

test('backoff grows exponentially, is jittered and capped', () => {
  const cfg = { baseMs: 1000, maxMs: 60_000 };
  assert.equal(computeBackoff(1, cfg, () => 1), 1000);
  assert.equal(computeBackoff(1, cfg, () => 0), 500);
  assert.equal(computeBackoff(4, cfg, () => 1), 8000);
  assert.equal(computeBackoff(20, cfg, () => 1), 60_000);
});
