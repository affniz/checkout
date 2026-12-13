const int = (v, d) => (v === undefined || v === '' ? d : Number.parseInt(v, 10));
const float = (v, d) => (v === undefined || v === '' ? d : Number.parseFloat(v));

export function loadConfig(env = process.env) {
  return {
    port: int(env.PORT, 3000),
    dbPath: env.DB_PATH ?? './data/checkout.db',
    servicesUrl: env.SERVICES_URL ?? 'http://127.0.0.1:4010',
    fakeServices: {
      port: int(env.FAKE_SERVICES_PORT, 4010),
      failureRate: float(env.FAKE_FAILURE_RATE, 0),
      latencyMs: int(env.FAKE_LATENCY_MS, 0),
    },
    adminToken: env.ADMIN_TOKEN || null,
    httpTimeoutMs: int(env.HTTP_TIMEOUT_MS, 5000),
    worker: {
      concurrency: int(env.WORKER_CONCURRENCY, 4),
      pollIntervalMs: int(env.WORKER_POLL_MS, 250),
      leaseMs: int(env.WORKER_LEASE_MS, 60_000),
      maxAttempts: int(env.JOB_MAX_ATTEMPTS, 8),
      backoff: { baseMs: int(env.JOB_BACKOFF_BASE_MS, 1000), maxMs: int(env.JOB_BACKOFF_MAX_MS, 300_000) },
    },
  };
}
