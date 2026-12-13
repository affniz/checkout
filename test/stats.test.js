import { test, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { placeOrder } from '../src/orders.js';
import { getStats } from '../src/stats.js';
import { createApi } from '../src/api.js';
import { setup, order } from './helpers.js';

let t;
beforeEach(async () => (t = await setup()));
afterEach(() => t.teardown());

test('backlog distinguishes ready jobs from jobs waiting on the reservation', () => {
  placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 2 }]));
  placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }]));
  const s = getStats(t.db);

  assert.equal(s.orders.placed, 2);
  assert.equal(s.orders.revenueCents, 3 * 1200);
  assert.deepEqual(
    { ready: s.backlog.ready, waiting: s.backlog.waitingOnDependency, running: s.backlog.running },
    { ready: 2, waiting: 6, running: 0 },
  );
  assert.ok(s.backlog.oldestReadyWaitMs >= 0);
  const mug = s.stock.find((p) => p.sku === 'MUG-001');
  assert.deepEqual([mug.reserved, mug.pendingReservation, mug.available], [0, 3, 47]);
});

test('every attempt is recorded, and the stats reflect retries and dead jobs', async () => {
  placeOrder(t.db, order([{ sku: 'TEE-001', quantity: 1 }]));
  placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }]));
  t.fake.injectFault('billing', 'error_before', 2); // both billing jobs fail once, then succeed
  t.fake.injectFault('email', 'reject'); // one confirmation email dies
  await t.makeWorker({ workerId: 'w-test' }).runUntilIdle();

  const s = getStats(t.db);
  assert.deepEqual(s.attempts.totals, { succeeded: 7, retry: 2, dead: 1 });
  assert.equal(s.attempts.total, 10);
  assert.equal(s.attempts.failureRate, 0.3);
  assert.equal(s.attempts.buckets.length, 30);
  assert.equal(s.attempts.buckets.reduce((n, b) => n + b.succeeded + b.retry + b.dead, 0), 10);

  const billing = s.pipeline.find((p) => p.type === 'sync_billing');
  assert.equal(billing.done, 2);
  assert.equal(billing.attempts, 4);
  assert.equal(billing.failureRate, 0.5);
  assert.ok(billing.durationMs.p50 >= 0);
  assert.equal(s.pipeline.find((p) => p.type === 'send_confirmation_email').dead, 1);

  assert.equal(s.deadJobsTotal, 1);
  assert.equal(s.deadJobs[0].type, 'send_confirmation_email');
  assert.equal(s.orders.byStatus.needs_attention, 1);
  assert.equal(s.orders.byStatus.completed, 1);
  assert.equal(s.recentFailures.length, 3);
  assert.deepEqual(s.workers.map((w) => [w.id, w.attempts, w.succeeded]), [['w-test', 10, 7]]);
  assert.equal(s.recentOrders.length, 2);
  assert.ok(s.recentOrders.every((o) => o.jobs.length === 4));
});

test('dashboard is served, and /admin is locked when ADMIN_TOKEN is set', async () => {
  const server = createApi({ db: t.db, adminToken: 'sekret-token-123' });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const base = `http://127.0.0.1:${server.address().port}`;
  try {
    const page = await fetch(`${base}/dashboard`);
    assert.equal(page.status, 200);
    assert.match(page.headers.get('content-type'), /text\/html/);
    assert.match(page.headers.get('content-security-policy'), /default-src 'self'/);
    assert.match(await page.text(), /Checkout operations/);
    assert.equal((await fetch(`${base}/dashboard/app.js`)).status, 200);

    assert.equal((await fetch(`${base}/admin/stats`)).status, 401);
    assert.equal((await fetch(`${base}/admin/stats`, { headers: { authorization: 'Bearer wrong' } })).status, 401);
    const auth = { authorization: 'Bearer sekret-token-123' };
    const ok = await fetch(`${base}/admin/stats?window=1h`, { headers: auth });
    assert.equal(ok.status, 200);
    assert.equal((await ok.json()).window.key, '1h');
    assert.equal((await fetch(`${base}/admin/stats?window=7d`, { headers: auth })).status, 400);
    // The public API is unaffected by the admin token.
    assert.equal((await fetch(`${base}/products`)).status, 200);
  } finally {
    server.closeAllConnections();
    await new Promise((r) => server.close(r));
  }
});
