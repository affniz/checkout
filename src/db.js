import { DatabaseSync } from 'node:sqlite';
import { mkdirSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';

const SCHEMA = readFileSync(new URL('./schema.sql', import.meta.url), 'utf8');

export function openDb(path) {
  if (path !== ':memory:') mkdirSync(dirname(path), { recursive: true });
  const db = new DatabaseSync(path);
  db.exec(`
    PRAGMA journal_mode = WAL;     -- readers don't block the writer (API + worker processes)
    PRAGMA synchronous = NORMAL;
    PRAGMA busy_timeout = 5000;    -- wait for the write lock instead of failing with SQLITE_BUSY
    PRAGMA foreign_keys = ON;
  `);
  db.exec(SCHEMA);
  return db;
}

const depthByDb = new WeakMap();

/**
 * Run `fn` inside a transaction. The outermost call uses BEGIN IMMEDIATE so
 * the write lock is taken up front (no lock-upgrade deadlocks between
 * processes); nested calls use savepoints.
 *
 * `fn` must be synchronous: awaiting inside a transaction would let other
 * code on the same connection interleave with it.
 */
export function transaction(db, fn) {
  const depth = depthByDb.get(db) ?? 0;
  const savepoint = `sp_${depth}`;
  db.exec(depth === 0 ? 'BEGIN IMMEDIATE' : `SAVEPOINT ${savepoint}`);
  depthByDb.set(db, depth + 1);
  try {
    const result = fn(db);
    if (result && typeof result.then === 'function') {
      throw new Error('transaction() callback must be synchronous');
    }
    db.exec(depth === 0 ? 'COMMIT' : `RELEASE ${savepoint}`);
    return result;
  } catch (err) {
    try {
      db.exec(depth === 0 ? 'ROLLBACK' : `ROLLBACK TO ${savepoint}; RELEASE ${savepoint}`);
    } catch {
      // The transaction may already have been rolled back by SQLite itself.
    }
    throw err;
  } finally {
    depthByDb.set(db, depth);
  }
}
