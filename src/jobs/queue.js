import { randomUUID } from 'node:crypto';
import { transaction } from '../db.js';
import { LeaseLostError, PermanentError } from '../errors.js';

/**
 * Insert a job. Call this inside the caller's transaction so the job commits
 * (or rolls back) together with the business data that caused it.
 */
export function enqueue(db, { orderId, type, payload = {}, dependsOnJobId = null, maxAttempts = 8, runAt }, now) {
  const { lastInsertRowid } = db
    .prepare(
      `INSERT INTO jobs (order_id, type, payload, depends_on_job_id, max_attempts, run_at, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
    )
    .run(orderId, type, JSON.stringify(payload), dependsOnJobId, maxAttempts, runAt ?? now, now, now);
  return Number(lastInsertRowid);
}

/**
 * Atomically claim the next runnable job and take a lease on it.
 *
 * Runnable = pending and due, OR running with an expired lease (its worker
 * crashed or hung). A job whose dependency is not yet `done` is skipped.
 * This is a single UPDATE ... RETURNING statement, so two workers (even in
 * different processes) can never claim the same job.
 */
export function claimNext(db, { workerId, leaseMs, now }) {
  const lockToken = `${workerId}/${randomUUID()}`;
  return (
    db
      .prepare(
        `UPDATE jobs
            SET status = 'running', attempts = attempts + 1,
                locked_by = ?, locked_until = ?, updated_at = ?
          WHERE id = (
                SELECT j.id
                  FROM jobs j
                  LEFT JOIN jobs dep ON dep.id = j.depends_on_job_id
                 WHERE ((j.status = 'pending' AND j.run_at <= ?)
                     OR (j.status = 'running' AND j.locked_until <= ?))
                   AND (j.depends_on_job_id IS NULL OR dep.status = 'done')
                 ORDER BY j.run_at, j.id
                 LIMIT 1)
        RETURNING *`,
      )
      .get(lockToken, now + leaseMs, now, now, now) ?? null
  );
}

/**
 * Mark a claimed job done. `apply` (optional) runs in the same transaction,
 * so a handler's local DB writes commit exactly once together with the job's
 * completion. If the lease was lost meanwhile, nothing is written.
 */
export function completeJob(db, job, { now, apply }) {
  return transaction(db, () => {
    const { changes } = db
      .prepare(
        `UPDATE jobs
            SET status = 'done', locked_by = NULL, locked_until = NULL,
                last_error = NULL, completed_at = ?, updated_at = ?
          WHERE id = ? AND status = 'running' AND locked_by = ?`,
      )
      .run(now, now, job.id, job.locked_by);
    if (changes === 0) throw new LeaseLostError(job.id);
    if (apply) apply(db);
    recordAttempt(db, job, { now, outcome: 'succeeded' });
    refreshOrderStatus(db, job.order_id, now);
  });
}

/**
 * Record a failed attempt: schedule a retry with exponential backoff, or mark
 * the job dead when the error is permanent or attempts are exhausted.
 * Returns { outcome: 'retry' | 'dead' | 'lease_lost', delayMs? }.
 */
export function failJob(db, job, err, { now, backoff, random = Math.random }) {
  return transaction(db, () => {
    const current = db.prepare('SELECT status, locked_by FROM jobs WHERE id = ?').get(job.id);
    if (current?.status !== 'running' || current.locked_by !== job.locked_by) {
      return { outcome: 'lease_lost' };
    }

    const message = truncate(`${err?.name ?? 'Error'}: ${err?.message ?? String(err)}`, 2000);
    const permanent = err instanceof PermanentError;
    if (permanent || job.attempts >= job.max_attempts) {
      db.prepare(
        `UPDATE jobs SET status = 'dead', locked_by = NULL, locked_until = NULL,
                last_error = ?, updated_at = ?
          WHERE id = ?`,
      ).run(message, now, job.id);
      recordAttempt(db, job, { now, outcome: 'dead', error: message });
      cancelDependents(db, job.id, now);
      refreshOrderStatus(db, job.order_id, now);
      return { outcome: 'dead', reason: permanent ? 'permanent_error' : 'max_attempts_exhausted' };
    }

    const delayMs = Math.max(computeBackoff(job.attempts, backoff, random), err?.retryAfterMs ?? 0);
    db.prepare(
      `UPDATE jobs SET status = 'pending', locked_by = NULL, locked_until = NULL,
              last_error = ?, run_at = ?, updated_at = ?
        WHERE id = ?`,
    ).run(message, now + delayMs, now, job.id);
    recordAttempt(db, job, { now, outcome: 'retry', error: message });
    return { outcome: 'retry', delayMs };
  });
}

/** Exponential backoff with jitter: a random delay in [exp/2, exp], capped at maxMs. */
export function computeBackoff(attempt, { baseMs, maxMs }, random = Math.random) {
  const exp = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
  return Math.round(exp / 2 + random() * (exp / 2));
}

/** Operator action: re-run a dead job (and revive the jobs that were cancelled because of it). */
export function retryDeadJob(db, jobId, now) {
  return transaction(db, () => {
    const job = db.prepare('SELECT * FROM jobs WHERE id = ?').get(jobId);
    if (!job) return null;
    if (job.status !== 'dead') return { job, retried: false };
    db.prepare(
      `UPDATE jobs SET status = 'pending', attempts = 0, run_at = ?, updated_at = ? WHERE id = ?`,
    ).run(now, now, jobId);
    reviveDependents(db, jobId, now);
    refreshOrderStatus(db, job.order_id, now);
    return { job: db.prepare('SELECT * FROM jobs WHERE id = ?').get(jobId), retried: true };
  });
}

/** Number of jobs that still have work to do (pending or running). */
export function countActiveJobs(db) {
  return db.prepare(`SELECT COUNT(*) AS n FROM jobs WHERE status IN ('pending', 'running')`).get().n;
}

/** Derive the order's status from the status of its jobs. */
export function refreshOrderStatus(db, orderId, now) {
  const counts = Object.fromEntries(
    db
      .prepare('SELECT status, COUNT(*) AS n FROM jobs WHERE order_id = ? GROUP BY status')
      .all(orderId)
      .map((r) => [r.status, r.n]),
  );
  const total = Object.values(counts).reduce((a, b) => a + b, 0);
  let status = 'placed';
  if (counts.dead) status = 'needs_attention';
  else if (total > 0 && counts.done === total) status = 'completed';
  db.prepare('UPDATE orders SET status = ?, updated_at = ? WHERE id = ? AND status <> ?').run(
    status,
    now,
    orderId,
    status,
  );
}

/** Append to the attempt log. `job` is the row as claimed, so updated_at is the claim time. */
function recordAttempt(db, job, { now, outcome, error = null }) {
  db.prepare(
    `INSERT INTO job_attempts (job_id, order_id, type, worker_id, attempt, started_at, finished_at, outcome, error)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
  ).run(job.id, job.order_id, job.type, String(job.locked_by).split('/')[0], job.attempts, job.updated_at, now, outcome, error);
}

function cancelDependents(db, jobId, now) {
  const dependents = db
    .prepare(`SELECT id FROM jobs WHERE depends_on_job_id = ? AND status = 'pending'`)
    .all(jobId);
  for (const { id } of dependents) {
    db.prepare(
      `UPDATE jobs SET status = 'cancelled', last_error = ?, updated_at = ? WHERE id = ?`,
    ).run(`cancelled: dependency job ${jobId} is dead`, now, id);
    cancelDependents(db, id, now);
  }
}

function reviveDependents(db, jobId, now) {
  const dependents = db
    .prepare(`SELECT id FROM jobs WHERE depends_on_job_id = ? AND status = 'cancelled'`)
    .all(jobId);
  for (const { id } of dependents) {
    db.prepare(
      `UPDATE jobs SET status = 'pending', attempts = 0, last_error = NULL, run_at = ?, updated_at = ?
        WHERE id = ?`,
    ).run(now, now, id);
    reviveDependents(db, id, now);
  }
}

function truncate(s, n) {
  return s.length > n ? `${s.slice(0, n - 1)}…` : s;
}
