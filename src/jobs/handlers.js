import { PermanentError } from '../errors.js';

/**
 * Job handlers. Delivery is at-least-once (a worker can crash after the side
 * effect but before marking the job done), so every handler is idempotent:
 *   - external calls send a stable Idempotency-Key derived from the order,
 *     so a retry returns the original result instead of repeating the effect;
 *   - local DB writes are returned as `apply(db)` and committed by the worker
 *     in the same transaction that marks the job done (exactly-once locally).
 */
export function createHandlers({ services }) {
  return {
    reserve_stock: async ({ job }) => ({
      apply: (db) => reserveStock(db, job.order_id, Date.now()),
    }),

    send_confirmation_email: async ({ db, job }) => {
      const { order, items } = loadOrder(db, job.order_id);
      const lines = items.map((i) => `  ${i.quantity} × ${i.name} (${i.sku}) @ ${money(i.unit_price_cents, order.currency)}`);
      const result = await services.email.send(
        {
          to: order.customer_email,
          subject: `Order ${order.public_id} confirmed`,
          text: [
            'Thanks for your order!',
            '',
            ...lines,
            '',
            `Total: ${money(order.total_cents, order.currency)}`,
            `Order reference: ${order.public_id}`,
          ].join('\n'),
        },
        `${order.public_id}:confirmation-email`,
      );
      return { result };
    },

    notify_warehouse: async ({ db, job }) => {
      const { order, items } = loadOrder(db, job.order_id);
      const shipment = await services.warehouse.createShipment(
        {
          orderRef: order.public_id,
          items: items.map((i) => ({ sku: i.sku, quantity: i.quantity })),
        },
        `${order.public_id}:warehouse-shipment`,
      );
      return {
        result: shipment,
        apply: (tx) =>
          tx.prepare('UPDATE orders SET warehouse_shipment_id = ? WHERE id = ?').run(shipment.shipmentId, order.id),
      };
    },

    sync_billing: async ({ db, job }) => {
      const { order, items } = loadOrder(db, job.order_id);
      const invoice = await services.billing.createInvoice(
        {
          externalRef: order.public_id,
          customerEmail: order.customer_email,
          currency: order.currency,
          lines: items.map((i) => ({ sku: i.sku, description: i.name, quantity: i.quantity, unitAmountCents: i.unit_price_cents })),
          totalCents: order.total_cents,
        },
        `${order.public_id}:billing-invoice`,
      );
      return {
        result: invoice,
        apply: (tx) => tx.prepare('UPDATE orders SET billing_invoice_id = ? WHERE id = ?').run(invoice.invoiceId, order.id),
      };
    },
  };
}

/**
 * Reserve stock for every line of the order, all or nothing. Runs inside the
 * worker's completion transaction. The conditional UPDATE is the real stock
 * check: it only succeeds while enough unreserved stock remains, so two orders
 * can never reserve the same last unit.
 */
export function reserveStock(db, orderId, now) {
  const already = db.prepare('SELECT COUNT(*) AS n FROM stock_reservations WHERE order_id = ?').get(orderId).n;
  if (already > 0) return; // reserved by an earlier delivery of this job

  const items = db.prepare('SELECT product_id, sku, quantity FROM order_items WHERE order_id = ?').all(orderId);
  const reserve = db.prepare(
    `UPDATE products SET stock_reserved = stock_reserved + ?
      WHERE id = ? AND stock_on_hand - stock_reserved >= ?`,
  );
  const record = db.prepare(
    'INSERT INTO stock_reservations (order_id, product_id, quantity, created_at) VALUES (?, ?, ?, ?)',
  );
  for (const item of items) {
    if (reserve.run(item.quantity, item.product_id, item.quantity).changes === 0) {
      // Throwing rolls back the reservations already made for earlier lines.
      throw new PermanentError(`insufficient stock to reserve ${item.quantity} × ${item.sku}`);
    }
    record.run(orderId, item.product_id, item.quantity, now);
  }
}

function loadOrder(db, orderId) {
  const order = db.prepare('SELECT * FROM orders WHERE id = ?').get(orderId);
  if (!order) throw new PermanentError(`order ${orderId} not found`);
  const items = db
    .prepare('SELECT sku, name, quantity, unit_price_cents FROM order_items WHERE order_id = ? ORDER BY sku')
    .all(orderId);
  return { order, items };
}

function money(cents, currency) {
  return new Intl.NumberFormat('en-US', { style: 'currency', currency }).format(cents / 100);
}
