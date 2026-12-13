import http from 'node:http';
import { readFileSync } from 'node:fs';
import { createHash, timingSafeEqual } from 'node:crypto';
import { HttpError } from './errors.js';
import { getOrder, placeOrder } from './orders.js';
import { retryDeadJob } from './jobs/queue.js';
import { getStats, WINDOWS } from './stats.js';

// The dashboard is three static files; the page itself holds no data; it reads /admin/stats.
const DASHBOARD_FILES = {
  '/dashboard': ['index.html', 'text/html; charset=utf-8'],
  '/dashboard/app.js': ['app.js', 'text/javascript; charset=utf-8'],
  '/dashboard/styles.css': ['styles.css', 'text/css; charset=utf-8'],
};
const loadDashboardFile = (name) => readFileSync(new URL(`./dashboard/${name}`, import.meta.url));

const MAX_BODY_BYTES = 100 * 1024;
const silentLogger = { info() {}, warn() {}, error() {} };

/**
 * HTTP API (no framework, just node:http).
 *
 *   GET  /health
 *   GET  /products
 *   POST /orders                        Idempotency-Key header supported
 *   GET  /orders/:id
 *   GET  /dashboard                     operations dashboard (reads /admin/stats)
 *   GET  /admin/stats?window=15m|1h|24h
 *   GET  /admin/jobs?status=dead
 *   POST /admin/jobs/:id/retry
 *   POST /admin/products/:sku/restock   { "quantity": 10 }
 *
 * When `adminToken` is set, /admin/* requires `Authorization: Bearer <token>`.
 */
export function createApi({ db, logger = silentLogger, maxAttempts = 8, adminToken = null }) {
  // Re-read the dashboard files on every request in development so edits show up on refresh.
  const dashboardCache = new Map();
  const dashboardFile = (name) => {
    if (process.env.NODE_ENV !== 'production') return loadDashboardFile(name);
    if (!dashboardCache.has(name)) dashboardCache.set(name, loadDashboardFile(name));
    return dashboardCache.get(name);
  };
  const expectedToken = adminToken ? createHash('sha256').update(adminToken).digest() : null;
  const isAuthorized = (req) => {
    if (!expectedToken) return true;
    const header = req.headers.authorization ?? '';
    const given = header.startsWith('Bearer ') ? header.slice(7) : '';
    return timingSafeEqual(createHash('sha256').update(given).digest(), expectedToken);
  };

  const routes = [
    ['GET', /^\/health$/, () => [200, { ok: true }]],

    ['GET', /^\/products$/, () => [
      200,
      {
        products: db
          .prepare('SELECT sku, name, price_cents, stock_on_hand, stock_reserved FROM products ORDER BY sku')
          .all()
          .map((p) => ({
            sku: p.sku,
            name: p.name,
            priceCents: p.price_cents,
            stockOnHand: p.stock_on_hand,
            stockReserved: p.stock_reserved,
            available: p.stock_on_hand - p.stock_reserved,
          })),
      },
    ]],

    ['POST', /^\/orders$/, async (req, res) => {
      const idempotencyKey = req.headers['idempotency-key'] ?? null;
      if (idempotencyKey !== null && (idempotencyKey.length < 8 || idempotencyKey.length > 200)) {
        throw new HttpError(400, 'invalid_idempotency_key', 'Idempotency-Key must be 8–200 characters');
      }
      const body = await readJson(req);
      const { order, replayed } = placeOrder(db, body, { idempotencyKey, maxAttempts });
      res.setHeader('location', `/orders/${order.id}`);
      if (replayed) res.setHeader('idempotent-replayed', 'true');
      else logger.info('order placed', { orderId: order.id, totalCents: order.totalCents });
      return [replayed ? 200 : 201, order];
    }],

    ['GET', /^\/orders\/(?<id>ord_[a-f0-9]+)$/, (req, res, { id }) => {
      const order = getOrder(db, id);
      if (!order) throw new HttpError(404, 'not_found', `Order ${id} not found`);
      return [200, order];
    }],

    ['GET', /^\/admin\/stats$/, (req, res, params, url) => {
      const window = url.searchParams.get('window') ?? '15m';
      if (!WINDOWS[window]) throw new HttpError(400, 'invalid_window', `window must be one of ${Object.keys(WINDOWS).join(', ')}`);
      res.setHeader('cache-control', 'no-store');
      return [200, getStats(db, { window })];
    }],

    ['GET', /^\/admin\/jobs$/, (req, res, params, url) => {
      const status = url.searchParams.get('status');
      const rows = status
        ? db.prepare('SELECT j.*, o.public_id FROM jobs j JOIN orders o ON o.id = j.order_id WHERE j.status = ? ORDER BY j.id DESC LIMIT 200').all(status)
        : db.prepare('SELECT j.*, o.public_id FROM jobs j JOIN orders o ON o.id = j.order_id ORDER BY j.id DESC LIMIT 200').all();
      return [200, {
        jobs: rows.map((j) => ({
          id: j.id, orderId: j.public_id, type: j.type, status: j.status, attempts: j.attempts,
          maxAttempts: j.max_attempts, runAt: new Date(j.run_at).toISOString(), lastError: j.last_error,
        })),
      }];
    }],

    ['POST', /^\/admin\/jobs\/(?<id>\d+)\/retry$/, (req, res, { id }) => {
      const result = retryDeadJob(db, Number(id), Date.now());
      if (!result) throw new HttpError(404, 'not_found', `Job ${id} not found`);
      if (!result.retried) throw new HttpError(409, 'not_dead', `Job ${id} is ${result.job.status}, only dead jobs can be retried`);
      logger.info('dead job re-queued', { jobId: Number(id) });
      return [202, { id: result.job.id, status: result.job.status }];
    }],

    ['POST', /^\/admin\/products\/(?<sku>[^/]+)\/restock$/, async (req, res, { sku }) => {
      const { quantity } = await readJson(req);
      if (!Number.isInteger(quantity) || quantity < 1) throw new HttpError(400, 'validation_failed', 'quantity must be a positive integer');
      const { changes } = db.prepare('UPDATE products SET stock_on_hand = stock_on_hand + ? WHERE sku = ?').run(quantity, decodeURIComponent(sku));
      if (!changes) throw new HttpError(404, 'not_found', `Unknown SKU: ${sku}`);
      return [200, db.prepare('SELECT sku, stock_on_hand AS stockOnHand, stock_reserved AS stockReserved FROM products WHERE sku = ?').get(decodeURIComponent(sku))];
    }],
  ];

  return http.createServer(async (req, res) => {
    const url = new URL(req.url, 'http://localhost');
    try {
      const file = DASHBOARD_FILES[url.pathname];
      if (file && req.method === 'GET') {
        res.writeHead(200, {
          'content-type': file[1],
          'cache-control': 'no-cache',
          'content-security-policy': "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
          'x-content-type-options': 'nosniff',
        });
        return res.end(dashboardFile(file[0]));
      }
      if (url.pathname.startsWith('/admin/') && !isAuthorized(req)) {
        throw new HttpError(401, 'unauthorized', 'Admin endpoints need Authorization: Bearer <ADMIN_TOKEN>');
      }
      const matches = routes.filter(([, re]) => re.test(url.pathname));
      if (matches.length === 0) throw new HttpError(404, 'not_found', `No route for ${url.pathname}`);
      const route = matches.find(([method]) => method === req.method);
      if (!route) throw new HttpError(405, 'method_not_allowed', `${req.method} not allowed on ${url.pathname}`);
      const params = route[1].exec(url.pathname).groups ?? {};
      const [status, body] = await route[2](req, res, params, url);
      send(res, status, body);
    } catch (err) {
      if (err instanceof HttpError) {
        send(res, err.status, { error: { code: err.code, message: err.message, ...(err.details && { details: err.details }) } });
      } else {
        logger.error('unhandled error', { method: req.method, path: url.pathname, error: err.stack });
        send(res, 500, { error: { code: 'internal_error', message: 'Internal server error' } });
      }
    }
  });
}

async function readJson(req) {
  if (!/^application\/json\b/i.test(req.headers['content-type'] ?? '')) {
    throw new HttpError(415, 'unsupported_media_type', 'Content-Type must be application/json');
  }
  let size = 0;
  const chunks = [];
  for await (const chunk of req) {
    size += chunk.length;
    if (size > MAX_BODY_BYTES) throw new HttpError(413, 'payload_too_large', `Body exceeds ${MAX_BODY_BYTES} bytes`);
    chunks.push(chunk);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new HttpError(400, 'invalid_json', 'Body is not valid JSON');
  }
}

function send(res, status, body) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}
