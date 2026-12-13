import { test, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { placeOrder, ORDER_JOBS } from '../src/orders.js';
import { HttpError } from '../src/errors.js';
import { setup, order } from './helpers.js';

let t;
beforeEach(async () => (t = await setup()));
afterEach(() => t.teardown());

const count = (table) => t.db.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get().n;

test('writes the order, its items and all four jobs, priced from the catalogue', () => {
  const { order: o, replayed } = placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 2 }, { sku: 'TEE-001', quantity: 1 }]));

  assert.equal(replayed, false);
  assert.match(o.id, /^ord_[a-f0-9]{16}$/);
  assert.equal(o.status, 'placed');
  assert.equal(o.totalCents, 2 * 1200 + 2500);
  assert.deepEqual(o.items.map((i) => [i.sku, i.quantity]), [['MUG-001', 2], ['TEE-001', 1]]);
  assert.deepEqual(o.jobs.map((j) => j.type), ORDER_JOBS.map((j) => j.type));
  assert.ok(o.jobs.every((j) => j.status === 'pending' && j.attempts === 0));

  const reserve = t.db.prepare(`SELECT * FROM jobs WHERE type = 'reserve_stock'`).get();
  const dependents = t.db.prepare('SELECT type FROM jobs WHERE depends_on_job_id = ? ORDER BY type').all(reserve.id);
  assert.deepEqual(dependents.map((j) => j.type), ['notify_warehouse', 'send_confirmation_email', 'sync_billing']);

  // Placing an order does not touch stock: reserving it is the job's work.
  assert.equal(t.product('MUG-001').stock_reserved, 0);
});

test('is atomic: if any job insert fails, the order is rolled back too', () => {
  // Make the 4th job insert (sync_billing) blow up inside the transaction.
  t.db.exec(`CREATE TRIGGER boom BEFORE INSERT ON jobs WHEN NEW.type = 'sync_billing'
             BEGIN SELECT RAISE(ABORT, 'simulated failure'); END`);

  assert.throws(() => placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }])), /simulated failure/);
  assert.equal(count('orders'), 0);
  assert.equal(count('order_items'), 0);
  assert.equal(count('jobs'), 0);

  t.db.exec('DROP TRIGGER boom');
  placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }]));
  assert.equal(count('orders'), 1);
  assert.equal(count('jobs'), 4);
});

test('an idempotency key replays the original order instead of creating a duplicate', () => {
  const body = order([{ sku: 'MUG-001', quantity: 1 }]);
  const first = placeOrder(t.db, body, { idempotencyKey: 'checkout-abc-123' });
  const second = placeOrder(t.db, structuredClone(body), { idempotencyKey: 'checkout-abc-123' });

  assert.equal(second.replayed, true);
  assert.equal(second.order.id, first.order.id);
  assert.equal(count('orders'), 1);
  assert.equal(count('jobs'), 4);
});

test('reusing an idempotency key with a different body is rejected', () => {
  placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }]), { idempotencyKey: 'checkout-abc-123' });
  assert.throws(
    () => placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 2 }]), { idempotencyKey: 'checkout-abc-123' }),
    (e) => e instanceof HttpError && e.status === 422 && e.code === 'idempotency_key_reused',
  );
});

test('validates input and merges duplicate SKUs', () => {
  const bad = [
    [{ customerEmail: 'nope', items: [{ sku: 'MUG-001', quantity: 1 }] }, 400],
    [order([]), 400],
    [order([{ sku: 'MUG-001', quantity: 0 }]), 400],
    [order([{ sku: 'MUG-001', quantity: 1.5 }]), 400],
    [order([{ sku: 'NOPE', quantity: 1 }]), 422],
    [order([{ sku: 'LAMP-001', quantity: 2 }]), 409],
  ];
  for (const [body, status] of bad) {
    assert.throws(() => placeOrder(t.db, body), (e) => e.status === status, JSON.stringify(body));
  }
  assert.equal(count('orders'), 0);

  const { order: o } = placeOrder(t.db, order([{ sku: 'MUG-001', quantity: 1 }, { sku: 'MUG-001', quantity: 2 }]));
  assert.deepEqual(o.items.map((i) => [i.sku, i.quantity]), [['MUG-001', 3]]);
});

test('checkout counts stock claimed by orders whose reservation has not run yet', () => {
  placeOrder(t.db, order([{ sku: 'POSTER-001', quantity: 3 }])); // 5 on hand, nothing reserved yet
  assert.throws(
    () => placeOrder(t.db, order([{ sku: 'POSTER-001', quantity: 3 }])),
    (e) => e.status === 409 && e.details.available === 2,
  );
  placeOrder(t.db, order([{ sku: 'POSTER-001', quantity: 2 }]));
  assert.throws(() => placeOrder(t.db, order([{ sku: 'POSTER-001', quantity: 1 }])), (e) => e.status === 409);
});
