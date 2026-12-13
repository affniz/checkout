import { loadConfig } from '../config.js';
import { openDb } from '../db.js';
import { createApi } from '../api.js';
import { createLogger } from '../logger.js';

const config = loadConfig();
const logger = createLogger('api');
const db = openDb(config.dbPath);
const server = createApi({ db, logger, maxAttempts: config.worker.maxAttempts, adminToken: config.adminToken });

server.listen(config.port, () => logger.info('api listening', { port: config.port, db: config.dbPath }));

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => {
    logger.info('shutting down', { signal });
    server.close(() => {
      db.close();
      process.exit(0);
    });
    server.closeIdleConnections();
  });
}
