import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { openDb } from '../src/db.js';
import { seedProducts } from '../src/seed.js';
import { createFakeServices } from '../src/fake-services.js';
import { createServiceClients } from '../src/http-client.js';
import { createHandlers } from '../src/jobs/handlers.js';
import { Worker } from '../src/jobs/worker.js';

/** A temp database seeded with products, fake services, and a fast worker. */
export async function setup({ products, httpTimeoutMs = 300, fake: fakeOpts = {} } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'checkout-test-'));
  const db = openDb(join(dir, 'test.db'));
  seedProducts(db, products);

  const fake = createFakeServices({ hangMs: 2000, ...fakeOpts });
  const servicesUrl = await fake.listen(0);
  const services = createServiceClients({ baseUrl: servicesUrl, timeoutMs: httpTimeoutMs });
  const handlers = createHandlers({ services });

  const makeWorker = (opts = {}) =>
    new Worker({ db, handlers, concurrency: 4, pollIntervalMs: 5, leaseMs: 5000, backoff: { baseMs: 5, maxMs: 20 }, ...opts });

  return {
    db,
    fake,
    handlers,
    makeWorker,
    product: (sku) => db.prepare('SELECT * FROM products WHERE sku = ?').get(sku),
    async teardown() {
      await fake.close();
      db.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

export const order = (items, customerEmail = 'ada@example.com') => ({ customerEmail, items });
