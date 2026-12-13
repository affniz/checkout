// Everything in one process for local development: fake services, API and worker.
import { loadConfig } from '../config.js';
import { openDb } from '../db.js';
import { createApi } from '../api.js';
import { createLogger } from '../logger.js';
import { createFakeServices } from '../fake-services.js';
import { createServiceClients } from '../http-client.js';
import { createHandlers } from '../jobs/handlers.js';
import { Worker } from '../jobs/worker.js';
import { seedProducts } from '../seed.js';

const config = loadConfig();
const db = openDb(config.dbPath);
const seeded = seedProducts(db);

const fake = createFakeServices({ failureRate: config.fakeServices.failureRate, latencyMs: config.fakeServices.latencyMs });
const servicesUrl = await fake.listen(config.fakeServices.port);

const worker = new Worker({
  db,
  handlers: createHandlers({ services: createServiceClients({ baseUrl: servicesUrl, timeoutMs: config.httpTimeoutMs }) }),
  logger: createLogger('worker'),
  ...config.worker,
});
worker.start();

const logger = createLogger('api');
const api = createApi({ db, logger, maxAttempts: config.worker.maxAttempts, adminToken: config.adminToken });
api.listen(config.port, () =>
  logger.info('dev stack up', { api: `http://127.0.0.1:${config.port}`, fakeServices: servicesUrl, seededProducts: seeded }),
);

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, async () => {
    api.close();
    api.closeIdleConnections();
    await worker.stop();
    await fake.close();
    db.close();
    process.exit(0);
  });
}
