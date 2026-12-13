import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { createApi } from '../src/api.js';
import { setup } from './helpers.js';

let t;
let base;
let server;
before(async () => {
  t = await setup();
  server = createApi({ db: t.db });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${server.address().port}`;
});
after(async () => {
  server.closeAllConnections();
  await new Promise((r) => server.close(r));
  await t.teardown();
});

const post = (path, body, headers = {}) =>
  fetch(base + path, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body: JSON.stringify(body) });

test('checkout end to end over HTTP', async () => {
  const res = await post(
    '/orders',
    { customerEmail: 'Grace@Example.com', items: [{ sku: 'TEE-001', quantity: 2 }] },
    { 'idempotency-key': 'cart-7f3a9c21' },
  );
  assert.equal(res.status, 201);
  const placed = await res.json();
  assert.equal(res.headers.get('location'), `/orders/${placed.id}`);
  assert.equal(placed.customerEmail, 'grace@example.com');
  assert.equal(placed.totalCents, 5000);
  assert.equal(placed.jobs.length, 4);

  // Client retries (e.g. after a network blip): same order back, 200, no duplicate.
  const retry = await post(
    '/orders',
    { customerEmail: 'Grace@Example.com', items: [{ sku: 'TEE-001', quantity: 2 }] },
    { 'idempotency-key': 'cart-7f3a9c21' },
  );
  assert.equal(retry.status, 200);
  assert.equal(retry.headers.get('idempotent-replayed'), 'true');
  assert.equal((await retry.json()).id, placed.id);

  await t.makeWorker().runUntilIdle();

  const got = await (await fetch(`${base}/orders/${placed.id}`)).json();
  assert.equal(got.status, 'completed');
  assert.ok(got.billingInvoiceId?.startsWith('in_'));
  assert.ok(got.warehouseShipmentId?.startsWith('shp_'));

  const products = (await (await fetch(`${base}/products`)).json()).products;
  assert.equal(products.find((p) => p.sku === 'TEE-001').available, 18);
});

test('error responses', async () => {
  const cases = [
    [await post('/orders', { customerEmail: 'x', items: [] }), 400, 'validation_failed'],
    [await post('/orders', { customerEmail: 'a@b.co', items: [{ sku: 'NOPE', quantity: 1 }] }), 422, 'unknown_sku'],
    [await post('/orders', { customerEmail: 'a@b.co', items: [{ sku: 'LAMP-001', quantity: 5 }] }), 409, 'insufficient_stock'],
    [await fetch(`${base}/orders`, { method: 'POST', body: '{"a":', headers: { 'content-type': 'application/json' } }), 400, 'invalid_json'],
    [await fetch(`${base}/orders`, { method: 'POST', body: 'hi' }), 415, 'unsupported_media_type'],
    [await fetch(`${base}/orders/ord_0000`), 404, 'not_found'],
    [await fetch(`${base}/orders`, { method: 'DELETE' }), 405, 'method_not_allowed'],
  ];
  for (const [res, status, code] of cases) {
    assert.equal(res.status, status);
    assert.equal((await res.json()).error.code, code);
  }
});

test('admin: list dead jobs and retry them after restocking', async () => {
  t.db.prepare(`UPDATE products SET stock_on_hand = 2 WHERE sku = 'LAMP-001'`).run();
  const a = await (await post('/orders', { customerEmail: 'a@example.com', items: [{ sku: 'LAMP-001', quantity: 1 }] })).json();
  const b = await (await post('/orders', { customerEmail: 'b@example.com', items: [{ sku: 'LAMP-001', quantity: 1 }] })).json();
  t.db.prepare(`UPDATE products SET stock_on_hand = 1 WHERE sku = 'LAMP-001'`).run(); // stock count corrected
  await t.makeWorker().runUntilIdle();

  const { jobs: dead } = await (await fetch(`${base}/admin/jobs?status=dead`)).json();
  assert.equal(dead.length, 1);
  assert.equal(dead[0].type, 'reserve_stock');
  assert.ok([a.id, b.id].includes(dead[0].orderId));

  assert.equal((await post('/admin/jobs/999999/retry', {})).status, 404);
  assert.equal((await post('/admin/products/LAMP-001/restock', { quantity: 1 })).status, 200);
  const retried = await post(`/admin/jobs/${dead[0].id}/retry`, {});
  assert.equal(retried.status, 202);
  assert.equal((await post(`/admin/jobs/${dead[0].id}/retry`, {})).status, 409);

  await t.makeWorker().runUntilIdle();
  const order = await (await fetch(`${base}/orders/${dead[0].orderId}`)).json();
  assert.equal(order.status, 'completed');
});
