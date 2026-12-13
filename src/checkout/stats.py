"""Everything the operations dashboard shows, read from PgRelay's tables and ours.

PgRelay's statuses are translated to the dashboard's vocabulary:
  job:     pending -> pending, leased -> running, succeeded -> done,
           dead_letter -> dead, cancelled -> cancelled
  attempt: succeeded -> succeeded; a failed / timeout / lease_expired attempt is
           "dead" if it was the job's final attempt and the job is dead-lettered,
           otherwise "retry".
"""

from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from checkout.orders import JOB_NAMES, PGRELAY_TO_STATE, derive_order_status, latest_jobs_by_order

WINDOWS: dict[str, tuple[timedelta, timedelta]] = {
    "15m": (timedelta(minutes=15), timedelta(seconds=30)),
    "1h": (timedelta(hours=1), timedelta(minutes=2)),
    "24h": (timedelta(hours=24), timedelta(minutes=30)),
}
JOB_STATES = ["pending", "running", "done", "dead", "cancelled"]

ATTEMPT_OUTCOME_SQL = """
CASE WHEN a.status = 'succeeded' THEN 'succeeded'
     WHEN j.status = 'dead_letter' AND a.attempt_number = j.attempt_count THEN 'dead'
     ELSE 'retry' END
"""

# Latest job of each type for the given orders (a replay supersedes the dead original).
ORDER_PROGRESS_SQL = """
WITH o AS (
    SELECT public_id, total_cents, created_at FROM orders WHERE created_at >= :since
), latest AS (
    SELECT DISTINCT ON (j.dedupe_key, j.name) j.dedupe_key, j.name, j.status, j.completed_at
    FROM pgrelay_job j JOIN o ON o.public_id = j.dedupe_key
    ORDER BY j.dedupe_key, j.name, j.created_at DESC
)
SELECT o.public_id, o.total_cents, o.created_at,
       count(l.name) AS jobs,
       count(*) FILTER (WHERE l.status = 'succeeded') AS succeeded,
       count(*) FILTER (WHERE l.status IN ('dead_letter', 'cancelled')) AS failed,
       max(l.completed_at) AS finished_at
FROM o LEFT JOIN latest l ON l.dedupe_key = o.public_id
GROUP BY o.public_id, o.total_cents, o.created_at
"""


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def _ms(delta: timedelta | None) -> float | None:
    return None if delta is None else delta.total_seconds() * 1000


async def get_stats(session: AsyncSession, *, window: str = "15m", queue: str = "orders") -> dict[str, Any]:
    span, bucket = WINDOWS.get(window, WINDOWS["15m"])
    now: datetime = (await session.execute(text("SELECT now()"))).scalar_one()
    # Align buckets to wall-clock boundaries so columns don't shift on every poll.
    bucket_s = bucket.total_seconds()
    end = datetime.fromtimestamp(-(-now.timestamp() // bucket_s) * bucket_s, tz=now.tzinfo)
    count = int(span / bucket)
    since = end - count * bucket
    params = {"since": since, "queue": queue}

    return {
        "generatedAt": now.isoformat(),
        "window": {"key": window if window in WINDOWS else "15m", "since": since.isoformat(),
                   "bucketMs": bucket_s * 1000},
        "orders": await _orders(session, params),
        "backlog": await _backlog(session, queue),
        "attempts": await _attempts(session, params, since, bucket, count),
        "pipeline": await _pipeline(session, params),
        "workers": await _workers(session, params, now),
        **await _dead_jobs(session, queue),
        "recentFailures": await _recent_failures(session, params),
        "recentOrders": await _recent_orders(session),
        "stock": await _stock(session),
    }


async def _orders(session: AsyncSession, params: dict[str, Any]) -> dict[str, Any]:
    rows = (await session.execute(text(ORDER_PROGRESS_SQL), params)).mappings().all()
    by_status = {"processing": 0, "completed": 0, "needs_attention": 0}
    durations = []
    for r in rows:
        if r["failed"]:
            by_status["needs_attention"] += 1
        elif r["jobs"] == len(JOB_NAMES) and r["succeeded"] == len(JOB_NAMES):
            by_status["completed"] += 1
            durations.append(_ms(r["finished_at"] - r["created_at"]))
        else:
            by_status["processing"] += 1
    needs_attention_all_time = (await session.execute(text("""
        SELECT count(DISTINCT dedupe_key) FROM (
            SELECT DISTINCT ON (dedupe_key, name) dedupe_key, status
            FROM pgrelay_job WHERE dedupe_key IS NOT NULL
            ORDER BY dedupe_key, name, created_at DESC
        ) latest WHERE status IN ('dead_letter', 'cancelled')
    """))).scalar_one()
    return {
        "placed": len(rows),
        "revenueCents": sum(r["total_cents"] for r in rows),
        "byStatus": by_status,
        "needsAttentionAllTime": needs_attention_all_time,
        "timeToCompleteMs": {"p50": _percentile(durations, 50), "p95": _percentile(durations, 95)},
    }


async def _backlog(session: AsyncSession, queue: str) -> dict[str, Any]:
    r = (await session.execute(text("""
        SELECT count(*) FILTER (WHERE status = 'pending' AND available_at <= now()) AS ready,
               count(*) FILTER (WHERE status = 'pending' AND available_at > now()) AS scheduled,
               count(*) FILTER (WHERE status = 'leased') AS running,
               count(*) FILTER (WHERE status = 'leased' AND locked_until < now()) AS stale,
               now() - min(available_at) FILTER (WHERE status = 'pending' AND available_at <= now()) AS oldest
        FROM pgrelay_job WHERE queue_name = :queue AND status IN ('pending', 'leased')
    """), {"queue": queue})).mappings().one()
    return {
        "ready": r["ready"], "scheduledRetry": r["scheduled"], "running": r["running"],
        "staleLeases": r["stale"], "oldestReadyWaitMs": _ms(r["oldest"]),
        "total": r["ready"] + r["scheduled"] + r["running"],
    }


async def _attempts(session: AsyncSession, params: dict[str, Any], since: datetime, bucket: timedelta,
                    count: int) -> dict[str, Any]:
    buckets = [{"start": (since + i * bucket).isoformat(), "succeeded": 0, "retry": 0, "dead": 0}
               for i in range(count)]
    rows = (await session.execute(text(f"""
        SELECT floor(extract(epoch FROM a.finished_at - :since) / :bucket_s)::int AS b,
               {ATTEMPT_OUTCOME_SQL} AS outcome, count(*) AS n
        FROM pgrelay_attempt a JOIN pgrelay_job j ON j.id = a.job_id
        WHERE a.finished_at >= :since AND j.queue_name = :queue
        GROUP BY 1, 2
    """), {**params, "bucket_s": bucket.total_seconds()})).mappings().all()
    totals = {"succeeded": 0, "retry": 0, "dead": 0}
    for r in rows:
        buckets[min(count - 1, max(0, r["b"]))][r["outcome"]] += r["n"]
        totals[r["outcome"]] += r["n"]
    total = sum(totals.values())
    return {"buckets": buckets, "totals": totals, "total": total,
            "failureRate": (totals["retry"] + totals["dead"]) / total if total else None}


async def _pipeline(session: AsyncSession, params: dict[str, Any]) -> list[dict[str, Any]]:
    by_name = {name: {"type": name, **{s: 0 for s in JOB_STATES}} for name in JOB_NAMES}
    rows = (await session.execute(text("""
        SELECT latest.name, latest.status, count(*) AS n FROM (
            SELECT DISTINCT ON (j.dedupe_key, j.name) j.name, j.status
            FROM pgrelay_job j JOIN orders o ON o.public_id = j.dedupe_key
            WHERE o.created_at >= :since AND j.queue_name = :queue
            ORDER BY j.dedupe_key, j.name, j.created_at DESC
        ) latest GROUP BY 1, 2
    """), params)).mappings().all()
    for r in rows:
        if r["name"] in by_name:
            by_name[r["name"]][PGRELAY_TO_STATE[r["status"]]] = r["n"]

    attempts = (await session.execute(text("""
        SELECT j.name, count(*) AS attempts,
               count(*) FILTER (WHERE a.status <> 'succeeded') AS failed,
               percentile_disc(0.5) WITHIN GROUP (ORDER BY a.duration_ms) FILTER (WHERE a.status = 'succeeded') AS p50,
               percentile_disc(0.95) WITHIN GROUP (ORDER BY a.duration_ms) FILTER (WHERE a.status = 'succeeded') AS p95
        FROM pgrelay_attempt a JOIN pgrelay_job j ON j.id = a.job_id
        WHERE a.finished_at >= :since AND j.queue_name = :queue
        GROUP BY j.name
    """), params)).mappings().all()
    for name in by_name:
        by_name[name].update(attempts=0, failureRate=None, durationMs={"p50": None, "p95": None})
    for r in attempts:
        if r["name"] in by_name:
            by_name[r["name"]].update(attempts=r["attempts"], failureRate=r["failed"] / r["attempts"],
                                      durationMs={"p50": r["p50"], "p95": r["p95"]})
    return [by_name[name] for name in JOB_NAMES]


async def _workers(session: AsyncSession, params: dict[str, Any], now: datetime) -> list[dict[str, Any]]:
    rows = (await session.execute(text("""
        SELECT w.worker_id, w.hostname, w.last_heartbeat_at,
               coalesce(a.attempts, 0) AS attempts, coalesce(a.succeeded, 0) AS succeeded,
               coalesce(l.running, 0) AS running, coalesce(l.stale, 0) AS stale
        FROM pgrelay_worker w
        LEFT JOIN (
            SELECT worker_id, count(*) AS attempts, count(*) FILTER (WHERE status = 'succeeded') AS succeeded
            FROM pgrelay_attempt WHERE finished_at >= :since GROUP BY worker_id
        ) a ON a.worker_id = w.worker_id
        LEFT JOIN (
            SELECT locked_by, count(*) AS running, count(*) FILTER (WHERE locked_until < now()) AS stale
            FROM pgrelay_job WHERE status = 'leased' GROUP BY locked_by
        ) l ON l.locked_by = w.worker_id
        WHERE w.last_heartbeat_at >= :since OR a.attempts > 0 OR l.running > 0
        ORDER BY w.last_heartbeat_at DESC
    """), params)).mappings().all()
    return [{"id": r["worker_id"], "hostname": r["hostname"], "attempts": r["attempts"],
             "succeeded": r["succeeded"], "running": r["running"], "staleLeases": r["stale"],
             "lastSeen": _iso(r["last_heartbeat_at"])} for r in rows]


# Dead-lettered jobs that have not been replayed yet: the ones an operator must act on.
UNRESOLVED_DEAD_SQL = """
FROM pgrelay_job j
WHERE j.queue_name = :queue AND j.status = 'dead_letter'
  AND NOT EXISTS (SELECT 1 FROM pgrelay_job r WHERE r.replayed_from_job_id = j.id)
"""


async def _dead_jobs(session: AsyncSession, queue: str) -> dict[str, Any]:
    total = (await session.execute(text(f"SELECT count(*) {UNRESOLVED_DEAD_SQL}"), {"queue": queue})).scalar_one()
    rows = (await session.execute(text(f"""
        SELECT j.id, j.name, j.dedupe_key, j.attempt_count, j.last_error_type, j.last_error_message, j.completed_at
        {UNRESOLVED_DEAD_SQL} ORDER BY j.completed_at DESC LIMIT 50
    """), {"queue": queue})).mappings().all()
    return {
        "deadJobsTotal": total,
        "deadJobs": [{"id": str(r["id"]), "type": r["name"], "orderId": r["dedupe_key"],
                      "attempts": r["attempt_count"],
                      "lastError": f"{r['last_error_type']}: {r['last_error_message']}",
                      "diedAt": _iso(r["completed_at"])} for r in rows],
    }


async def _recent_failures(session: AsyncSession, params: dict[str, Any]) -> list[dict[str, Any]]:
    rows = (await session.execute(text(f"""
        SELECT a.finished_at, j.name, j.dedupe_key, a.attempt_number, a.worker_id,
               a.error_type, a.error_message, {ATTEMPT_OUTCOME_SQL} AS outcome
        FROM pgrelay_attempt a JOIN pgrelay_job j ON j.id = a.job_id
        WHERE a.status <> 'succeeded' AND a.finished_at >= :since AND j.queue_name = :queue
        ORDER BY a.finished_at DESC LIMIT 12
    """), params)).mappings().all()
    return [{"at": _iso(r["finished_at"]), "type": r["name"], "orderId": r["dedupe_key"],
             "attempt": r["attempt_number"], "outcome": r["outcome"], "worker": r["worker_id"],
             "error": f"{r['error_type']}: {r['error_message']}"} for r in rows]


async def _recent_orders(session: AsyncSession) -> list[dict[str, Any]]:
    orders = (await session.execute(text("""
        SELECT public_id, customer_email, total_cents, currency, created_at
        FROM orders ORDER BY id DESC LIMIT 12
    """))).mappings().all()
    jobs = await latest_jobs_by_order(session, [o["public_id"] for o in orders])
    out = []
    for o in orders:
        mine = jobs.get(o["public_id"], {})
        out.append({
            "id": o["public_id"], "customerEmail": o["customer_email"], "totalCents": o["total_cents"],
            "currency": o["currency"], "createdAt": _iso(o["created_at"]),
            "status": derive_order_status([j["status"] for j in mine.values()]),
            "jobs": [{"type": name,
                      "status": PGRELAY_TO_STATE.get(mine[name]["status"], "pending") if name in mine else "missing",
                      "attempts": mine[name]["attempt_count"] if name in mine else 0}
                     for name in JOB_NAMES],
        })
    return out


async def _stock(session: AsyncSession) -> list[dict[str, Any]]:
    rows = (await session.execute(text("""
        SELECT p.sku, p.name, p.stock_on_hand, p.stock_reserved,
               coalesce((SELECT sum(oi.quantity) FROM order_items oi JOIN orders o ON o.id = oi.order_id
                         WHERE oi.product_id = p.id AND o.stock_status = 'pending'), 0) AS pending
        FROM products p ORDER BY p.sku
    """))).mappings().all()
    return [{"sku": r["sku"], "name": r["name"], "onHand": r["stock_on_hand"], "reserved": r["stock_reserved"],
             "pendingReservation": int(r["pending"]),
             "available": max(0, r["stock_on_hand"] - r["stock_reserved"] - int(r["pending"]))} for r in rows]


def _percentile(values: list[float | None], p: int) -> float | None:
    clean = sorted(v for v in values if v is not None)
    if not clean:
        return None
    return clean[min(len(clean) - 1, max(0, -(-p * len(clean) // 100) - 1))]
