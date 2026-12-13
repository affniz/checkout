import { loadConfig } from '../config.js';
import { createFakeServices } from '../fake-services.js';
import { createLogger } from '../logger.js';

const { fakeServices } = loadConfig();
const logger = createLogger('fake-services');
const services = createFakeServices({ failureRate: fakeServices.failureRate, latencyMs: fakeServices.latencyMs });
const url = await services.listen(fakeServices.port);
logger.info('fake email/warehouse/billing listening', { url, failureRate: fakeServices.failureRate });

process.once('SIGINT', () => services.close().then(() => process.exit(0)));
process.once('SIGTERM', () => services.close().then(() => process.exit(0)));
