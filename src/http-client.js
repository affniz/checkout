import { PermanentError, RetryableError } from './errors.js';

/**
 * POST JSON and classify failures so the job queue knows what to do:
 * network errors, timeouts, 408, 429 and 5xx are retryable; other 4xx are permanent.
 */
export async function postJson(url, body, { idempotencyKey, timeoutMs = 5000 } = {}) {
  const path = new URL(url).pathname;
  let res;
  let text;
  try {
    res = await fetch(url, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        ...(idempotencyKey ? { 'idempotency-key': idempotencyKey } : {}),
      },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
    });
    text = await res.text();
  } catch (err) {
    const reason = err?.name === 'TimeoutError' ? `timed out after ${timeoutMs}ms` : err?.message;
    throw new RetryableError(`POST ${path} failed: ${reason}`, { cause: err });
  }

  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = text;
  }
  if (res.ok) return data;

  const detail = typeof data === 'string' ? data : JSON.stringify(data);
  const message = `POST ${path} responded ${res.status}: ${detail}`;
  if (res.status >= 500 || res.status === 408 || res.status === 429) {
    throw new RetryableError(message, { retryAfterMs: parseRetryAfter(res.headers.get('retry-after')) });
  }
  throw new PermanentError(message);
}

function parseRetryAfter(value) {
  if (!value) return undefined;
  const seconds = Number(value);
  if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
  const date = Date.parse(value);
  return Number.isNaN(date) ? undefined : Math.max(0, date - Date.now());
}

/** Clients for the (fake) external services the order jobs talk to. */
export function createServiceClients({ baseUrl, timeoutMs }) {
  const post = (path, body, idempotencyKey) => postJson(`${baseUrl}${path}`, body, { idempotencyKey, timeoutMs });
  return {
    email: { send: (message, key) => post('/email/messages', message, key) },
    warehouse: { createShipment: (shipment, key) => post('/warehouse/shipments', shipment, key) },
    billing: { createInvoice: (invoice, key) => post('/billing/invoices', invoice, key) },
  };
}
