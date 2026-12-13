import http from 'node:http';
import { createHash, randomBytes } from 'node:crypto';

/**
 * Stand-ins for the three external systems: an email provider, a warehouse
 * API and a billing API. Like real providers they honour Idempotency-Key
 * headers (same key + same body => the original response is replayed).
 *
 * Failures can be injected randomly (`failureRate`) or deterministically
 * (`injectFault`) in three flavours:
 *   - error_before: 503 before doing anything (the easy case)
 *   - error_after:  the work IS done, then a 500 is returned (a retry must not
 *                   duplicate it, which is what idempotency keys are for)
 *   - timeout:      the work IS done, then the response never arrives
 *   - reject:       400, a permanent failure (deterministic injection only)
 *
 * Inspect state with GET /_state; queue faults with POST /_faults.
 */
export function createFakeServices({ failureRate = 0, latencyMs = 0, hangMs = 30_000, random = Math.random } = {}) {
  const state = { emails: [], shipments: [], invoices: [], requests: [] };
  const idempotency = new Map(); // `${path}|${key}` -> { hash, status, body }
  const faults = []; // queued { service, mode }

  const routes = {
    '/email/messages': {
      service: 'email',
      validate: (b) => (typeof b.to === 'string' && typeof b.subject === 'string' && typeof b.text === 'string') || 'to, subject and text are required',
      handle: (b) => {
        const message = { messageId: id('msg'), to: b.to, subject: b.subject, text: b.text, sentAt: new Date().toISOString() };
        state.emails.push(message);
        return [202, { messageId: message.messageId, status: 'queued' }];
      },
    },
    '/warehouse/shipments': {
      service: 'warehouse',
      validate: (b) => (typeof b.orderRef === 'string' && Array.isArray(b.items) && b.items.length > 0) || 'orderRef and items are required',
      handle: (b) => {
        const shipment = { shipmentId: id('shp'), orderRef: b.orderRef, items: b.items, status: 'awaiting_pick' };
        state.shipments.push(shipment);
        return [201, { shipmentId: shipment.shipmentId, status: shipment.status }];
      },
    },
    '/billing/invoices': {
      service: 'billing',
      requireKey: true,
      validate: (b) => {
        if (typeof b.externalRef !== 'string' || !Array.isArray(b.lines)) return 'externalRef and lines are required';
        const sum = b.lines.reduce((s, l) => s + l.quantity * l.unitAmountCents, 0);
        return sum === b.totalCents || `totalCents ${b.totalCents} does not match sum of lines ${sum}`;
      },
      handle: (b) => {
        const invoice = { invoiceId: id('in'), externalRef: b.externalRef, customerEmail: b.customerEmail, totalCents: b.totalCents, currency: b.currency, status: 'open' };
        state.invoices.push(invoice);
        return [201, { invoiceId: invoice.invoiceId, status: invoice.status }];
      },
    },
  };

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, 'http://localhost');
    try {
      const raw = await readBody(req);
      if (req.method === 'GET' && url.pathname === '/_state') return send(res, 200, state);
      if (req.method === 'POST' && url.pathname === '/_faults') {
        const { service, mode = 'error_before', count = 1 } = JSON.parse(raw || '{}');
        api.injectFault(service, mode, count);
        return send(res, 200, { queued: faults.length });
      }
      if (req.method === 'POST' && url.pathname === '/_reset') {
        api.reset();
        return send(res, 200, { ok: true });
      }

      const route = routes[url.pathname];
      if (!route || req.method !== 'POST') return send(res, 404, { error: 'not_found' });

      let body;
      try {
        body = JSON.parse(raw);
      } catch {
        return send(res, 400, { error: 'invalid_json' });
      }
      const key = req.headers['idempotency-key'];
      state.requests.push({ path: url.pathname, idempotencyKey: key ?? null, at: new Date().toISOString() });
      if (latencyMs) await sleep(latencyMs);

      if (route.requireKey && !key) return send(res, 400, { error: 'idempotency_key_required' });
      const valid = route.validate(body);
      if (valid !== true) return send(res, 400, { error: 'validation_failed', message: valid });

      const hash = createHash('sha256').update(raw).digest('hex');
      const cacheKey = key && `${url.pathname}|${key}`;
      const fault = takeFault(route.service);

      if (fault === 'error_before') return send(res, 503, { error: 'service_unavailable' });
      if (fault === 'reject') return send(res, 400, { error: 'rejected', message: 'request rejected by provider' });

      const cached = cacheKey && idempotency.get(cacheKey);
      let status;
      let payload;
      if (cached) {
        if (cached.hash !== hash) return send(res, 422, { error: 'idempotency_key_reused_with_different_body' });
        [status, payload] = [cached.status, cached.body];
        res.setHeader('idempotent-replayed', 'true');
      } else {
        [status, payload] = route.handle(body);
        if (cacheKey) idempotency.set(cacheKey, { hash, status, body: payload });
      }

      if (fault === 'error_after') return send(res, 500, { error: 'internal_error' });
      if (fault === 'timeout') {
        await sleep(hangMs); // the client's timeout fires long before this
        return send(res, 504, { error: 'gateway_timeout' });
      }
      return send(res, status, payload);
    } catch (err) {
      return send(res, 500, { error: 'internal_error', message: err.message });
    }
  });

  function takeFault(service) {
    const i = faults.findIndex((f) => f.service === service);
    if (i >= 0) return faults.splice(i, 1)[0].mode;
    if (failureRate > 0 && random() < failureRate) {
      return ['error_before', 'error_after', 'timeout'][Math.floor(random() * 3)];
    }
    return null;
  }

  const api = {
    server,
    state,
    injectFault(service, mode = 'error_before', count = 1) {
      if (!['email', 'warehouse', 'billing'].includes(service)) throw new Error(`unknown service ${service}`);
      if (!['error_before', 'error_after', 'timeout', 'reject'].includes(mode)) throw new Error(`unknown mode ${mode}`);
      for (let i = 0; i < count; i++) faults.push({ service, mode });
    },
    reset() {
      state.emails.length = state.shipments.length = state.invoices.length = state.requests.length = 0;
      idempotency.clear();
      faults.length = 0;
    },
    async listen(port = 0, host = '127.0.0.1') {
      await new Promise((resolve) => server.listen(port, host, resolve));
      return `http://${host}:${server.address().port}`;
    },
    async close() {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
  return api;
}

function id(prefix) {
  return `${prefix}_${randomBytes(6).toString('hex')}`;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms).unref());
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    req.setEncoding('utf8');
    req.on('data', (chunk) => (data += chunk));
    req.on('end', () => resolve(data));
    req.on('error', reject);
  });
}

function send(res, status, body) {
  if (res.writableEnded || res.destroyed) return;
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}
