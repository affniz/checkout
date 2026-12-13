import { hostname } from 'node:os';
import { randomBytes } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { claimNext, completeJob, countActiveJobs, failJob } from './queue.js';
import { LeaseLostError, PermanentError } from '../errors.js';

const silentLogger = { info() {}, warn() {}, error() {} };

/**
 * Polls the jobs table and runs up to `concurrency` jobs at a time.
 * Several worker processes can share one database: claiming is atomic and
 * guarded by leases, so a job is only ever run by one worker at a time, and
 * a job whose worker died is picked up again once its lease expires.
 *
 * `leaseMs` must comfortably exceed the longest a handler can run (the HTTP
 * timeout), otherwise a slow-but-alive job could be claimed twice.
 */
export class Worker {
  #running = false;
  #loop = null;
  #inFlight = new Set();
  #wake = null;

  constructor({
    db,
    handlers,
    workerId = `${hostname()}:${process.pid}:${randomBytes(3).toString('hex')}`,
    concurrency = 4,
    pollIntervalMs = 250,
    leaseMs = 60_000,
    backoff = { baseMs: 1000, maxMs: 5 * 60_000 },
    logger = silentLogger,
    now = Date.now,
  }) {
    Object.assign(this, { db, handlers, workerId, concurrency, pollIntervalMs, leaseMs, backoff, logger, now });
  }

  start() {
    if (this.#running) return;
    this.#running = true;
    this.#loop = this.#run();
    this.logger.info('worker started', { workerId: this.workerId, concurrency: this.concurrency });
  }

  /** Stop claiming new jobs and wait for in-flight ones to finish. */
  async stop() {
    if (!this.#running) return;
    this.#running = false;
    this.#wake?.();
    await this.#loop;
    await Promise.allSettled(this.#inFlight);
    this.logger.info('worker stopped', { workerId: this.workerId });
  }

  /** Run until no job is pending or running (used by tests and the demo). */
  async runUntilIdle({ timeoutMs = 30_000 } = {}) {
    const deadline = Date.now() + timeoutMs;
    this.start();
    try {
      while (countActiveJobs(this.db) > 0 || this.#inFlight.size > 0) {
        if (Date.now() > deadline) throw new Error(`jobs still active after ${timeoutMs}ms`);
        await sleep(10);
      }
    } finally {
      await this.stop();
    }
  }

  async #run() {
    while (this.#running) {
      while (this.#running && this.#inFlight.size < this.concurrency) {
        let job;
        try {
          job = claimNext(this.db, { workerId: this.workerId, leaseMs: this.leaseMs, now: this.now() });
        } catch (err) {
          this.logger.error('failed to claim job', { error: err.message });
          break;
        }
        if (!job) break;
        const p = this.#execute(job).finally(() => {
          this.#inFlight.delete(p);
          this.#wake?.(); // a finished job may unblock a dependent one
        });
        this.#inFlight.add(p);
      }
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, this.pollIntervalMs);
        this.#wake = () => {
          clearTimeout(timer);
          resolve();
        };
      });
      this.#wake = null;
    }
  }

  async #execute(job) {
    const ctx = { jobId: job.id, type: job.type, orderId: job.order_id, attempt: job.attempts };
    const started = Date.now();
    try {
      const handler = this.handlers[job.type];
      if (!handler) throw new PermanentError(`no handler registered for job type "${job.type}"`);
      if (job.attempts > job.max_attempts) {
        // Only reachable when leases keep expiring (the job crashes or hangs its worker).
        throw new PermanentError(`exceeded ${job.max_attempts} attempts (lease expired repeatedly)`);
      }
      const outcome = await handler({ db: this.db, job, payload: JSON.parse(job.payload) });
      completeJob(this.db, job, { now: this.now(), apply: outcome?.apply });
      this.logger.info('job done', { ...ctx, ms: Date.now() - started });
    } catch (err) {
      if (err instanceof LeaseLostError) {
        this.logger.warn('job lease lost; result discarded', ctx);
        return;
      }
      try {
        const res = failJob(this.db, job, err, { now: this.now(), backoff: this.backoff });
        const log = res.outcome === 'dead' ? this.logger.error : this.logger.warn;
        log.call(this.logger, `job ${res.outcome === 'retry' ? 'failed, will retry' : res.outcome}`, {
          ...ctx,
          error: err.message,
          ...(res.delayMs !== undefined && { retryInMs: res.delayMs }),
          ...(res.reason && { reason: res.reason }),
        });
      } catch (recordErr) {
        // The lease will expire and the job will be retried anyway.
        this.logger.error('failed to record job failure', { ...ctx, error: recordErr.message });
      }
    }
  }
}
