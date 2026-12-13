import { loadConfig } from '../config.js';
import { openDb } from '../db.js';
import { createLogger } from '../logger.js';
import { createServiceClients } from '../http-client.js';
import { createHandlers } from '../jobs/handlers.js';
import { Worker } from '../jobs/worker.js';

const config = loadConfig();
const logger = createLogger('worker');
const db = openDb(config.dbPath);
const services = createServiceClients({ baseUrl: config.servicesUrl, timeoutMs: config.httpTimeoutMs });
const worker = new Worker({ db, handlers: createHandlers({ services }), logger, ...config.worker });

worker.start();

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, async () => {
    logger.info('draining in-flight jobs', { signal });
    await worker.stop();
    db.close();
    process.exit(0);
  });
}
