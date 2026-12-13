import { ORDER_JOBS } from './orders.js';

/** Time windows the dashboard offers, with the bucket size of the attempts chart. */
export const WINDOWS = {
  '15m': { ms: 15 * 60_000, bucketMs: 30_000 },
  '1h': { ms: 60 * 60_000, bucketMs: 2 * 60_000 },
  '24h': { ms: 24 * 60 * 60_000, bucketMs: 30 * 60_000 },
};

const JOB_TYPES = ORDER_JOBS.map((j) => j.type);
const JOB_STATUSES = ['pending', 'running', 'done', 'dead', 'cancelled'];

/**
 * Everything the operations dashboard shows, in one read. Figures labelled
 * "now" are the current state of the queue; everything else is scoped to the
 * selected window (orders placed / attempts finished within it).
 */
export function getStats(db, { window = '15m', now = Date.now() } = {}) {
  const win = WINDOWS[window] ?? WINDOWS['15m'];
  // Align buckets to wall-clock boundaries so they don't shift on every poll.
  const end = Math.ceil(now / win.bucketMs) * win.bucketMs;
  const bucketCount = Math.round(win.ms / win.bucketMs);
  const since = end - bucketCount * win.bucketMs;

  return {
    generatedAt: new Date(now).toISOString(),
    window: { key: WINDOWS[window] ? window : '15m', since: new Date(since).toISOString(), bucketMs: win.bucketMs },
    orders: orderStats(db, since),
    backlog: backlogStats(db, now),
    attempts: attemptStats(db, since, win.bucketMs, bucketCount),
    pipeline: pipelineStats(db, since),
    workers: workerStats(db, since, now),
    deadJobsTotal: db.prepare(`SELECT COUNT(*) AS n FROM jobs WHERE status = 'dead'`).get().n,
    deadJobs: deadJobs(db),
    recentFailures: recentFailures(db, since),
    recentOrders: recentOrders(db),
    stock: stockStats(db),
  };
}

function orderStats(db, since) {
  const byStatus = { placed: 0, completed: 0, needs_attention: 0 };
  for (const r of db.prepare('SELECT status, COUNT(*) AS n FROM orders WHERE created_at >= ? GROUP BY status').all(since)) {
    byStatus[r.status] = r.n;
  }
  const { n, revenue } = db
    .prepare('SELECT COUNT(*) AS n, COALESCE(SUM(total_cents), 0) AS revenue FROM orders WHERE created_at >= ?')
    .get(since);
  // Time from checkout until the last of the order's jobs finished.
  const durations = db
    .prepare(
      `SELECT MAX(j.completed_at) - o.created_at AS ms
         FROM orders o JOIN jobs j ON j.order_id = o.id
        WHERE o.status = 'completed' AND o.created_at >= ?
        GROUP BY o.id`,
    )
    .all(since)
    .map((r) => r.ms);
  const needsAttentionAllTime = db.prepare(`SELECT COUNT(*) AS n FROM orders WHERE status = 'needs_attention'`).get().n;
  return {
    placed: n,
    revenueCents: revenue,
    byStatus,
    needsAttentionAllTime,
    timeToCompleteMs: { p50: percentile(durations, 50), p95: percentile(durations, 95) },
  };
}

function backlogStats(db, now) {
  const rows = db
    .prepare(
      `SELECT j.status, j.run_at, j.locked_until, dep.status AS dep_status
         FROM jobs j LEFT JOIN jobs dep ON dep.id = j.depends_on_job_id
        WHERE j.status IN ('pending', 'running')`,
    )
    .all();
  const out = { ready: 0, scheduledRetry: 0, waitingOnDependency: 0, running: 0, staleLeases: 0, oldestReadyWaitMs: null };
  let oldestReady = Infinity;
  for (const r of rows) {
    if (r.status === 'running') {
      out.running++;
      if (r.locked_until <= now) out.staleLeases++; // its worker probably died
    } else if (r.dep_status && r.dep_status !== 'done') {
      out.waitingOnDependency++;
    } else if (r.run_at > now) {
      out.scheduledRetry++;
    } else {
      out.ready++;
      oldestReady = Math.min(oldestReady, r.run_at);
    }
  }
  if (oldestReady !== Infinity) out.oldestReadyWaitMs = now - oldestReady;
  out.total = rows.length;
  return out;
}

function attemptStats(db, since, bucketMs, bucketCount) {
  const buckets = Array.from({ length: bucketCount }, (_, i) => ({
    start: new Date(since + i * bucketMs).toISOString(),
    succeeded: 0,
    retry: 0,
    dead: 0,
  }));
  const rows = db
    .prepare(
      `SELECT (finished_at - ?) / ? AS bucket, outcome, COUNT(*) AS n
         FROM job_attempts WHERE finished_at >= ?
        GROUP BY bucket, outcome`,
    )
    .all(since, bucketMs, since);
  const totals = { succeeded: 0, retry: 0, dead: 0 };
  for (const r of rows) {
    const b = buckets[Math.min(bucketCount - 1, Math.floor(r.bucket))];
    if (b) b[r.outcome] += r.n;
    totals[r.outcome] += r.n;
  }
  const all = totals.succeeded + totals.retry + totals.dead;
  return { buckets, totals, total: all, failureRate: all ? (totals.retry + totals.dead) / all : null };
}

function pipelineStats(db, since) {
  const byType = Object.fromEntries(
    JOB_TYPES.map((type) => [type, { type, ...Object.fromEntries(JOB_STATUSES.map((s) => [s, 0])) }]),
  );
  // Jobs of orders placed in the window, by current status.
  for (const r of db
    .prepare(
      `SELECT j.type, j.status, COUNT(*) AS n FROM jobs j JOIN orders o ON o.id = j.order_id
        WHERE o.created_at >= ? GROUP BY j.type, j.status`,
    )
    .all(since)) {
    if (byType[r.type]) byType[r.type][r.status] = r.n;
  }
  // Attempts finished in the window: failure rate and run time per type.
  const attempts = db
    .prepare('SELECT type, outcome, finished_at - started_at AS ms FROM job_attempts WHERE finished_at >= ?')
    .all(since);
  for (const t of Object.values(byType)) {
    const mine = attempts.filter((a) => a.type === t.type);
    const ok = mine.filter((a) => a.outcome === 'succeeded').map((a) => a.ms);
    t.attempts = mine.length;
    t.failureRate = mine.length ? (mine.length - ok.length) / mine.length : null;
    t.durationMs = { p50: percentile(ok, 50), p95: percentile(ok, 95) };
  }
  return JOB_TYPES.map((t) => byType[t]);
}

function workerStats(db, since, now) {
  const workers = new Map();
  const get = (id) => {
    if (!workers.has(id)) workers.set(id, { id, attempts: 0, succeeded: 0, running: 0, lastSeen: null });
    return workers.get(id);
  };
  for (const r of db
    .prepare(
      `SELECT worker_id, COUNT(*) AS n, SUM(outcome = 'succeeded') AS ok, MAX(finished_at) AS last
         FROM job_attempts WHERE finished_at >= ? GROUP BY worker_id`,
    )
    .all(since)) {
    Object.assign(get(r.worker_id), { attempts: r.n, succeeded: r.ok, lastSeen: r.last });
  }
  for (const r of db.prepare(`SELECT locked_by, locked_until FROM jobs WHERE status = 'running'`).all()) {
    const w = get(String(r.locked_by).split('/')[0]);
    w.running++;
    if (r.locked_until <= now) w.staleLeases = (w.staleLeases ?? 0) + 1;
    w.lastSeen = Math.max(w.lastSeen ?? 0, now);
  }
  return [...workers.values()]
    .sort((a, b) => (b.lastSeen ?? 0) - (a.lastSeen ?? 0))
    .map((w) => ({ ...w, lastSeen: w.lastSeen ? new Date(w.lastSeen).toISOString() : null }));
}

function deadJobs(db) {
  return db
    .prepare(
      `SELECT j.id, j.type, j.attempts, j.last_error, j.updated_at, o.public_id
         FROM jobs j JOIN orders o ON o.id = j.order_id
        WHERE j.status = 'dead' ORDER BY j.updated_at DESC LIMIT 50`,
    )
    .all()
    .map((j) => ({
      id: j.id,
      type: j.type,
      orderId: j.public_id,
      attempts: j.attempts,
      lastError: j.last_error,
      diedAt: new Date(j.updated_at).toISOString(),
    }));
}

function recentFailures(db, since) {
  return db
    .prepare(
      `SELECT a.finished_at, a.type, a.attempt, a.outcome, a.error, a.worker_id, o.public_id
         FROM job_attempts a JOIN orders o ON o.id = a.order_id
        WHERE a.outcome <> 'succeeded' AND a.finished_at >= ?
        ORDER BY a.finished_at DESC, a.id DESC LIMIT 12`,
    )
    .all(since)
    .map((a) => ({
      at: new Date(a.finished_at).toISOString(),
      type: a.type,
      orderId: a.public_id,
      attempt: a.attempt,
      outcome: a.outcome,
      error: a.error,
      worker: a.worker_id,
    }));
}

function recentOrders(db) {
  const orders = db
    .prepare('SELECT id, public_id, customer_email, total_cents, currency, status, created_at FROM orders ORDER BY id DESC LIMIT 12')
    .all();
  const jobsFor = db.prepare('SELECT type, status, attempts FROM jobs WHERE order_id = ?');
  return orders.map((o) => {
    const jobs = Object.fromEntries(jobsFor.all(o.id).map((j) => [j.type, { status: j.status, attempts: j.attempts }]));
    return {
      id: o.public_id,
      customerEmail: o.customer_email,
      totalCents: o.total_cents,
      currency: o.currency,
      status: o.status,
      createdAt: new Date(o.created_at).toISOString(),
      jobs: JOB_TYPES.map((type) => ({ type, ...(jobs[type] ?? { status: 'missing', attempts: 0 }) })),
    };
  });
}

function stockStats(db) {
  return db
    .prepare(
      `SELECT p.sku, p.name, p.stock_on_hand, p.stock_reserved,
              COALESCE((SELECT SUM(oi.quantity) FROM order_items oi
                          JOIN jobs j ON j.order_id = oi.order_id AND j.type = 'reserve_stock'
                         WHERE oi.product_id = p.id AND j.status IN ('pending', 'running')), 0) AS pending
         FROM products p ORDER BY p.sku`,
    )
    .all()
    .map((p) => ({
      sku: p.sku,
      name: p.name,
      onHand: p.stock_on_hand,
      reserved: p.stock_reserved,
      pendingReservation: p.pending,
      available: Math.max(0, p.stock_on_hand - p.stock_reserved - p.pending),
    }));
}

function percentile(values, p) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)];
}
