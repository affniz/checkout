import { loadConfig } from '../src/config.js';
import { openDb } from '../src/db.js';
import { seedProducts } from '../src/seed.js';

const config = loadConfig();
const db = openDb(config.dbPath);
console.log(`seeded ${seedProducts(db)} product(s) into ${config.dbPath}`);
db.close();
