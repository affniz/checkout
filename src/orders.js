import { createHash, randomBytes } from 'node:crypto';
import { transaction } from './db.js';
import { HttpError } from './errors.js';
import { enqueue } from './jobs/queue.js';

/**
 * The side effects of placing an order. They are written to the jobs table in
 * the same transaction as the order and run asynchronously by the worker.
 * `dependsOn` makes a job wait until another job of the same order is done.
 */
export const ORDER_JOBS = [
  { type: 'reserve_stock' },
  // The rest wait for the reservation: don't confirm, ship or bill an order
  // whose stock could not be reserved. If it fails they are cancelled.
  { type: 'send_confirmation_email', dependsOn: 'reserve_stock' },
  { type: 'notify_warehouse', dependsOn: 'reserve_stock' },
  { type: 'sync_billing', dependsOn: 'reserve_stock' },
];

const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const MAX_LINES = 50;
const MAX_QTY_PER_SKU = 1000;

export function validateOrderInput(input) {
  if (!input || typeof input !== 'object' || Array.isArray(input)) {
    throw new HttpError(400, 'invalid_body', 'Request body must be a JSON object');
  }
  const errors = [];
  const customerEmail = typeof input.customerEmail === 'string' ? input.customerEmail.trim().toLowerCase() : '';
  if (!EMAIL_RE.test(customerEmail)) {
    errors.push({ field: 'customerEmail', message: 'must be a valid email address' });
  }

  const quantities = new Map(); // duplicate SKUs are merged
  if (!Array.isArray(input.items) || input.items.length === 0) {
    errors.push({ field: 'items', message: 'must be a non-empty array' });
  } else if (input.items.length > MAX_LINES) {
    errors.push({ field: 'items', message: `must contain at most ${MAX_LINES} lines` });
  } else {
    input.items.forEach((item, i) => {
      const sku = typeof item?.sku === 'string' ? item.sku.trim() : '';
      if (!sku) errors.push({ field: `items[${i}].sku`, message: 'is required' });
      if (!Number.isInteger(item?.quantity) || item.quantity < 1) {
        errors.push({ field: `items[${i}].quantity`, message: 'must be a positive integer' });
      }
      if (sku && Number.isInteger(item?.quantity) && item.quantity > 0) {
        quantities.set(sku, (quantities.get(sku) ?? 0) + item.quantity);
      }
    });
    for (const [sku, qty] of quantities) {
      if (qty > MAX_QTY_PER_SKU) errors.push({ field: 'items', message: `quantity for ${sku} exceeds ${MAX_QTY_PER_SKU}` });
    }
  }

  if (errors.length) throw new HttpError(400, 'validation_failed', 'Request validation failed', errors);
  const items = [...quantities].sort(([a], [b]) => a.localeCompare(b)).map(([sku, quantity]) => ({ sku, quantity }));
  return { customerEmail, items };
}

/**
 * Place an order: validate, price it from the catalogue, and write the order,
 * its items and all its jobs in ONE transaction. Either everything commits or
 * nothing does, so no order is ever left without its follow-up work and no
 * job ever refers to an order that does not exist.
 *
 * With an idempotency key, a retried request returns the original order
 * instead of creating a duplicate.
 */
export function placeOrder(db, input, { idempotencyKey = null, now = Date.now(), maxAttempts = 8 } = {}) {
  const request = validateOrderInput(input);
  const requestHash = createHash('sha256').update(JSON.stringify(request)).digest('hex');

  return transaction(db, () => {
    if (idempotencyKey) {
      const existing = db
        .prepare('SELECT public_id, request_hash FROM orders WHERE idempotency_key = ?')
        .get(idempotencyKey);
      if (existing) {
        if (existing.request_hash !== requestHash) {
          throw new HttpError(
            422,
            'idempotency_key_reused',
            'This Idempotency-Key was already used with a different request body',
          );
        }
        return { order: getOrder(db, existing.public_id), replayed: true };
      }
    }

    const pendingDemand = db.prepare(
      `SELECT COALESCE(SUM(oi.quantity), 0) AS n
         FROM order_items oi
         JOIN jobs j ON j.order_id = oi.order_id AND j.type = 'reserve_stock'
        WHERE oi.product_id = ? AND j.status IN ('pending', 'running')`,
    );
    const lines = request.items.map(({ sku, quantity }) => {
      const product = db.prepare('SELECT * FROM products WHERE sku = ?').get(sku);
      if (!product) throw new HttpError(422, 'unknown_sku', `Unknown SKU: ${sku}`, { sku });
      // Checkout-time availability: unreserved stock minus what earlier orders
      // have claimed but not yet reserved (their reserve_stock job hasn't run).
      // This runs under the write lock, so concurrent checkouts can't both
      // take the last unit. The reserve_stock job remains the authoritative,
      // atomic reservation (stock can still shrink, e.g. inventory corrections).
      const available = product.stock_on_hand - product.stock_reserved - pendingDemand.get(product.id).n;
      if (available < quantity) {
        throw new HttpError(409, 'insufficient_stock', `Only ${available} of ${sku} available`, {
          sku,
          available,
          requested: quantity,
        });
      }
      return { product, quantity };
    });
    const totalCents = lines.reduce((sum, l) => sum + l.product.price_cents * l.quantity, 0);

    const publicId = `ord_${randomBytes(8).toString('hex')}`;
    const orderId = Number(
      db
        .prepare(
          `INSERT INTO orders (public_id, idempotency_key, request_hash, customer_email, total_cents, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(publicId, idempotencyKey, requestHash, request.customerEmail, totalCents, now, now).lastInsertRowid,
    );

    const insertItem = db.prepare(
      `INSERT INTO order_items (order_id, product_id, sku, name, quantity, unit_price_cents) VALUES (?, ?, ?, ?, ?, ?)`,
    );
    for (const { product, quantity } of lines) {
      insertItem.run(orderId, product.id, product.sku, product.name, quantity, product.price_cents);
    }

    const jobIds = {};
    for (const { type, dependsOn } of ORDER_JOBS) {
      jobIds[type] = enqueue(
        db,
        { orderId, type, payload: { orderId: publicId }, dependsOnJobId: dependsOn ? jobIds[dependsOn] : null, maxAttempts },
        now,
      );
    }

    return { order: getOrder(db, publicId), replayed: false };
  });
}

/** Public representation of an order, including the state of its jobs. */
export function getOrder(db, publicId) {
  const order = db.prepare('SELECT * FROM orders WHERE public_id = ?').get(publicId);
  if (!order) return null;
  const items = db
    .prepare('SELECT sku, name, quantity, unit_price_cents FROM order_items WHERE order_id = ? ORDER BY sku')
    .all(order.id);
  const jobs = db
    .prepare('SELECT id, type, status, attempts, max_attempts, run_at, last_error FROM jobs WHERE order_id = ? ORDER BY id')
    .all(order.id);
  return {
    id: order.public_id,
    status: order.status,
    customerEmail: order.customer_email,
    currency: order.currency,
    totalCents: order.total_cents,
    items: items.map((i) => ({ sku: i.sku, name: i.name, quantity: i.quantity, unitPriceCents: i.unit_price_cents })),
    billingInvoiceId: order.billing_invoice_id,
    warehouseShipmentId: order.warehouse_shipment_id,
    jobs: jobs.map((j) => ({
      id: j.id,
      type: j.type,
      status: j.status,
      attempts: j.attempts,
      maxAttempts: j.max_attempts,
      nextRunAt: j.status === 'pending' ? new Date(j.run_at).toISOString() : null,
      lastError: j.last_error,
    })),
    createdAt: new Date(order.created_at).toISOString(),
    updatedAt: new Date(order.updated_at).toISOString(),
  };
}
