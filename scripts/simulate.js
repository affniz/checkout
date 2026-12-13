// Generates realistic checkout traffic against a running API, so the
// dashboard has something to show:
//   node scripts/simulate.js [--rate 2] [--duration 120] [--api http://127.0.0.1:3000]
// ~10% of checkouts are sent twice with the same Idempotency-Key (client retry),
// and products running low are restocked now and then (a delivery arriving).
import { randomUUID } from 'node:crypto';
import { parseArgs } from 'node:util';

const { values } = parseArgs({
  options: {
    rate: { type: 'string', default: '2' },
    duration: { type: 'string', default: '120' },
    api: { type: 'string', default: process.env.API_URL ?? 'http://127.0.0.1:3000' },
    token: { type: 'string', default: process.env.ADMIN_TOKEN ?? '' },
  },
});
const rate = Number(values.rate);
const until = Date.now() + Number(values.duration) * 1000;
const adminHeaders = values.token ? { authorization: `Bearer ${values.token}` } : {};
const counts = {};
const bump = (k) => (counts[k] = (counts[k] ?? 0) + 1);

const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];
const names = ['ada', 'grace', 'alan', 'edsger', 'barbara', 'ken', 'margaret', 'linus', 'radia', 'donald'];

async function checkout(products) {
  const lines = new Map();
  const n = 1 + Math.floor(Math.random() * 3);
  for (let i = 0; i < n; i++) {
    const p = pick(products);
    lines.set(p.sku, (lines.get(p.sku) ?? 0) + 1 + Math.floor(Math.random() * 2));
  }
  const body = JSON.stringify({
    customerEmail: `${pick(names)}.${Math.floor(Math.random() * 900 + 100)}@example.com`,
    items: [...lines].map(([sku, quantity]) => ({ sku, quantity })),
  });
  const headers = { 'content-type': 'application/json', 'idempotency-key': `sim-${randomUUID()}` };
  const send = () => fetch(`${values.api}/orders`, { method: 'POST', headers, body }).then((r) => bump(r.status));
  await send();
  if (Math.random() < 0.1) await send(); // client retry with the same key
}

async function restockLowProducts() {
  const { products } = await (await fetch(`${values.api}/products`)).json();
  for (const p of products) {
    if (p.available < 3 && Math.random() < 0.3) {
      await fetch(`${values.api}/admin/products/${encodeURIComponent(p.sku)}/restock`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...adminHeaders },
        body: JSON.stringify({ quantity: 10 + Math.floor(Math.random() * 20) }),
      });
      bump('restock');
    }
  }
  return products;
}

let products = await restockLowProducts();
let tick = 0;
while (Date.now() < until) {
  const started = Date.now();
  if (++tick % 5 === 0) products = await restockLowProducts();
  // Poisson-ish arrivals around `rate` per second.
  const burst = Math.random() < rate % 1 ? Math.ceil(rate) : Math.floor(rate);
  await Promise.all(Array.from({ length: burst }, () => checkout(products).catch(() => bump('network_error'))));
  await new Promise((r) => setTimeout(r, Math.max(0, 1000 - (Date.now() - started))));
}
console.log('responses by status:', counts);
