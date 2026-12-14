"""Everything the operations dashboard shows.

Sources:
  pgbaton.outbox        each order's five deliveries: pending, delivered or failed
  delivery_attempts     every attempt (this app logs them; pgbaton keeps only the latest)
  workers               worker heartbeats
  pgbaton.job_runs ...  scheduled jobs, through pgbaton.jobs.ahealth()

Outbox statuses are shown in the dashboard's vocabulary: delivered -> done,
failed -> dead, pending -> running while an attempt is in flight, otherwise pending.
A job a cancelled order skipped is "cancelled" instead; a declined payment shows as
declined in the order's dots. Two jobs only some orders have: the declined-card email
and refunds.
"""

from datetime import datetime, timedelta
from typing import Any

from pgbaton import jobs
from psycopg import AsyncConnection

from checkout.orders import (
    ALL_JOBS,
    REFUND_PAYMENT,
    SEND_PAYMENT_DECLINED_EMAIL,
    derive_order_status,
    job_applies,
    job_status,
    jobs_by_order,
)

WINDOWS: dict[str, tuple[timedelta, timedelta]] = {
    "15m": (timedelta(minutes=15), timedelta(seconds=30)),
    "1h": (timedelta(hours=1), timedelta(minutes=2)),
    "24h": (timedelta(hours=24), timedelta(minutes=30)),
}
JOB_STATES = ["pending", "running", "done", "cancelled", "dead"]


def _state(order: dict[str, Any], name: str, message: dict[str, Any] | None) -> str:
    status = job_status(order, name, message)
    if status in ("skipped", "declined"):
        return "cancelled" if status == "skipped" else "declined"
    if status == "delivered":
        return "done"
    if status == "failed":
        return "dead"
    return "running" if message and message["running"] else "pending"


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def _ms(delta: timedelta | None) -> float | None:
    return None if delta is None else delta.total_seconds() * 1000


async def _rows(conn: AsyncConnection, sql: str, params: Any = None) -> list[dict[str, Any]]:
    cur = await conn.execute(sql, params)
    return await cur.fetchall()


async def get_stats(conn: AsyncConnection, *, window: str = "15m", lease_seconds: float = 60) -> dict[str, Any]:
    span, bucket = WINDOWS.get(window, WINDOWS["15m"])
    now: datetime = (await _rows(conn, "SELECT now() AS now"))[0]["now"]
    # Align buckets to wall-clock boundaries so columns don't shift on every poll.
    bucket_s = bucket.total_seconds()
    end = datetime.fromtimestamp(-(-now.timestamp() // bucket_s) * bucket_s, tz=now.tzinfo)
    count = int(span / bucket)
    since = end - count * bucket
    params = {"since": since, "lease": lease_seconds}

    return {
        "generatedAt": now.isoformat(),
        "window": {"key": window if window in WINDOWS else "15m", "since": since.isoformat(),
                   "bucketMs": bucket_s * 1000},
        "orders": await _orders(conn, params),
        "backlog": await _backlog(conn, params),
        "attempts": await _attempts(conn, params, since, bucket, count),
        "pipeline": await _pipeline(conn, params),
        "workers": await _workers(conn, params),
        **await _dead_jobs(conn),
        "recentFailures": await _recent_failures(conn, params),
        "recentOrders": await _recent_orders(conn),
        "stock": await _stock(conn),
        "scheduledJobs": await _scheduled_jobs(conn),
    }


async def _orders(conn: AsyncConnection, params: dict[str, Any]) -> dict[str, Any]:
    rows = await _rows(conn, """
        SELECT o.public_id, o.total_cents, o.payment_status, o.created_at, o.completed_at, o.cancelled_at,
               EXISTS (SELECT 1 FROM pgbaton.outbox m WHERE m.key = o.public_id AND m.status = 'failed') AS failed
          FROM orders o WHERE o.created_at >= %(since)s
    """, params)
    by_status = {"processing": 0, "completed": 0, "needs_attention": 0, "cancelled": 0}
    durations = []
    for r in rows:
        status = derive_order_status(r["cancelled_at"] is not None, r["completed_at"] is not None,
                                     ["failed"] if r["failed"] else [])
        by_status[status] += 1
        if r["completed_at"]:
            durations.append(_ms(r["completed_at"] - r["created_at"]))
    attention = (await _rows(conn, """
        SELECT count(DISTINCT m.key) AS n FROM pgbaton.outbox m JOIN orders o ON o.public_id = m.key
         WHERE m.status = 'failed' AND o.completed_at IS NULL AND o.cancelled_at IS NULL
    """))[0]["n"]
    return {
        "placed": len(rows),
        # Money taken: paid orders only.
        "revenueCents": sum(r["total_cents"] for r in rows if r["payment_status"] == "paid"),
        "byStatus": by_status,
        "needsAttentionAllTime": attention,
        "timeToCompleteMs": {"p50": _percentile(durations, 50), "p95": _percentile(durations, 95)},
    }


async def _backlog(conn: AsyncConnection, params: dict[str, Any]) -> dict[str, Any]:
    r = (await _rows(conn, """
        SELECT count(*) FILTER (WHERE next_attempt_at <= now()) AS ready,
               count(*) FILTER (WHERE next_attempt_at > now()) AS not_due,
               now() - min(next_attempt_at) FILTER (WHERE next_attempt_at <= now()) AS oldest
          FROM pgbaton.outbox WHERE status = 'pending'
    """))[0]
    a = (await _rows(conn, """
        SELECT count(*) FILTER (WHERE started_at > now() - make_interval(secs => %(lease)s)) AS running,
               count(*) FILTER (WHERE started_at <= now() - make_interval(secs => %(lease)s)) AS stale
          FROM delivery_attempts WHERE finished_at IS NULL
    """, params))[0]
    # A claimed message isn't due (its lease pushed next_attempt_at forward), so the
    # not-yet-due ones are either in flight or waiting for a retry.
    scheduled = max(0, r["not_due"] - a["running"])
    return {
        "ready": r["ready"], "scheduledRetry": scheduled, "running": a["running"],
        "staleLeases": a["stale"], "oldestReadyWaitMs": _ms(r["oldest"]),
        "total": r["ready"] + r["not_due"],
    }


async def _attempts(conn: AsyncConnection, params: dict[str, Any], since: datetime, bucket: timedelta,
                    count: int) -> dict[str, Any]:
    buckets = [{"start": (since + i * bucket).isoformat(), "succeeded": 0, "retry": 0, "dead": 0}
               for i in range(count)]
    rows = await _rows(conn, """
        SELECT floor(extract(epoch FROM finished_at - %(since)s) / %(bucket_s)s)::int AS b, outcome, count(*) AS n
          FROM delivery_attempts WHERE finished_at >= %(since)s GROUP BY 1, 2
    """, {**params, "bucket_s": bucket.total_seconds()})
    totals = {"succeeded": 0, "retry": 0, "dead": 0}
    for r in rows:
        buckets[min(count - 1, max(0, r["b"]))][r["outcome"]] += r["n"]
        totals[r["outcome"]] += r["n"]
    total = sum(totals.values())
    return {"buckets": buckets, "totals": totals, "total": total,
            "failureRate": (totals["retry"] + totals["dead"]) / total if total else None}


async def _pipeline(conn: AsyncConnection, params: dict[str, Any]) -> list[dict[str, Any]]:
    by_name = {name: {"type": name, **{s: 0 for s in JOB_STATES}, "attempts": 0, "failureRate": None,
                      "durationMs": {"p50": None, "p95": None}} for name in ALL_JOBS}
    # A missing message was delivered and later pruned.
    for r in await _rows(conn, """
        SELECT d.name,
               count(*) FILTER (WHERE applies AND skip) AS cancelled,
               count(*) FILTER (WHERE applies AND NOT skip AND (m.id IS NULL OR m.status = 'delivered')) AS done,
               count(*) FILTER (WHERE applies AND NOT skip AND m.status = 'failed') AS dead,
               count(*) FILTER (WHERE applies AND NOT skip AND m.status = 'pending' AND r.message_id IS NOT NULL)
                   AS running,
               count(*) FILTER (WHERE applies AND NOT skip AND m.status = 'pending' AND r.message_id IS NULL)
                   AS pending
          FROM orders o
         CROSS JOIN unnest(%(names)s::text[]) AS d(name)
          LEFT JOIN pgbaton.outbox m ON m.key = o.public_id AND m.destination = d.name
          LEFT JOIN (SELECT DISTINCT message_id FROM delivery_attempts WHERE finished_at IS NULL) r
                 ON r.message_id = m.id
         CROSS JOIN LATERAL (SELECT
               -- Skipped: a job of a cancelled order whose work isn't on the order.
               o.cancelled_at IS NOT NULL AND (m.status IS DISTINCT FROM 'failed') AND CASE d.name
                   WHEN 'take_payment' THEN o.payment_id IS NULL
                   WHEN 'send_confirmation_email' THEN o.email_message_id IS NULL
                   WHEN 'notify_warehouse' THEN o.warehouse_shipment_id IS NULL
                   WHEN 'sync_billing' THEN o.billing_invoice_id IS NULL
                   ELSE false END AS skip,
               CASE d.name
                   WHEN %(declined_email)s THEN o.payment_status = 'declined'
                   WHEN %(refund)s THEN o.payment_status IN ('refunding', 'refunded')
                   ELSE true END AS applies) s
         WHERE o.created_at >= %(since)s
         GROUP BY d.name
    """, {**params, "names": ALL_JOBS, "declined_email": SEND_PAYMENT_DECLINED_EMAIL, "refund": REFUND_PAYMENT}):
        by_name[r["name"]].update({s: r[s] for s in JOB_STATES})

    for r in await _rows(conn, """
        SELECT destination, count(*) AS attempts, count(*) FILTER (WHERE outcome <> 'succeeded') AS failed,
               percentile_disc(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE outcome = 'succeeded') AS p50,
               percentile_disc(0.95) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE outcome = 'succeeded') AS p95
          FROM delivery_attempts WHERE finished_at >= %(since)s GROUP BY destination
    """, params):
        if r["destination"] in by_name:
            by_name[r["destination"]].update(attempts=r["attempts"], failureRate=r["failed"] / r["attempts"],
                                             durationMs={"p50": r["p50"], "p95": r["p95"]})
    return [by_name[name] for name in ALL_JOBS]


async def _workers(conn: AsyncConnection, params: dict[str, Any]) -> list[dict[str, Any]]:
    rows = await _rows(conn, """
        SELECT w.id, w.hostname, w.last_seen,
               coalesce(a.attempts, 0) AS attempts, coalesce(a.succeeded, 0) AS succeeded,
               coalesce(r.running, 0) AS running, coalesce(r.stale, 0) AS stale
          FROM workers w
          LEFT JOIN (SELECT worker_id, count(*) AS attempts, count(*) FILTER (WHERE outcome = 'succeeded') AS succeeded
                       FROM delivery_attempts WHERE finished_at >= %(since)s GROUP BY worker_id
                    ) a ON a.worker_id = w.id
          LEFT JOIN (SELECT worker_id,
                            count(*) FILTER (WHERE started_at > now() - make_interval(secs => %(lease)s)) AS running,
                            count(*) FILTER (WHERE started_at <= now() - make_interval(secs => %(lease)s)) AS stale
                       FROM delivery_attempts WHERE finished_at IS NULL GROUP BY worker_id
                    ) r ON r.worker_id = w.id
         WHERE w.last_seen >= %(since)s OR a.attempts > 0 OR r.running > 0
         ORDER BY w.last_seen DESC
    """, params)
    return [{"id": r["id"], "hostname": r["hostname"], "attempts": r["attempts"], "succeeded": r["succeeded"],
             "running": r["running"], "staleLeases": r["stale"], "lastSeen": _iso(r["last_seen"])} for r in rows]


async def _dead_jobs(conn: AsyncConnection) -> dict[str, Any]:
    total = (await _rows(conn, "SELECT count(*) AS n FROM pgbaton.outbox WHERE status = 'failed'"))[0]["n"]
    rows = await _rows(conn, """
        SELECT id, destination, key, attempts, last_error, last_attempt_at FROM pgbaton.outbox
         WHERE status = 'failed' ORDER BY last_attempt_at DESC NULLS LAST LIMIT 50
    """)
    return {
        "deadJobsTotal": total,
        "deadJobs": [{"id": r["id"], "type": r["destination"], "orderId": r["key"], "attempts": r["attempts"],
                      "lastError": r["last_error"], "diedAt": _iso(r["last_attempt_at"])} for r in rows],
    }


async def _recent_failures(conn: AsyncConnection, params: dict[str, Any]) -> list[dict[str, Any]]:
    rows = await _rows(conn, """
        SELECT finished_at, destination, order_id, attempt, outcome, worker_id, error FROM delivery_attempts
         WHERE outcome IN ('retry', 'dead') AND finished_at >= %(since)s ORDER BY finished_at DESC LIMIT 12
    """, params)
    return [{"at": _iso(r["finished_at"]), "type": r["destination"], "orderId": r["order_id"],
             "attempt": r["attempt"], "outcome": r["outcome"], "worker": r["worker_id"], "error": r["error"]}
            for r in rows]


async def _recent_orders(conn: AsyncConnection) -> list[dict[str, Any]]:
    orders = await _rows(conn, """
        SELECT * FROM orders ORDER BY id DESC LIMIT 12
    """)
    messages = await jobs_by_order(conn, [o["public_id"] for o in orders])
    out = []
    for o in orders:
        mine = messages[o["public_id"]]
        out.append({
            "id": o["public_id"], "customerEmail": o["customer_email"], "totalCents": o["total_cents"],
            "currency": o["currency"], "createdAt": _iso(o["created_at"]),
            "status": derive_order_status(o["cancelled_at"] is not None, o["completed_at"] is not None,
                                          [m["status"] for m in mine.values()]),
            "cancelReason": o["cancel_reason"],
            "paymentStatus": o["payment_status"],
            "jobs": [{"type": name, "status": _state(o, name, mine.get(name)),
                      "attempts": mine[name]["attempts"] if name in mine else 1}
                     for name in ALL_JOBS if job_applies(o, name)],
        })
    return out


async def _stock(conn: AsyncConnection) -> list[dict[str, Any]]:
    rows = await _rows(conn, """
        SELECT p.sku, p.name, p.stock_on_hand, p.stock_reserved,
               coalesce((SELECT sum(oi.quantity) FROM order_items oi JOIN orders o ON o.id = oi.order_id
                          WHERE oi.product_id = p.id AND o.stock_status = 'pending'), 0) AS pending
          FROM products p ORDER BY p.sku
    """)
    return [{"sku": r["sku"], "name": r["name"], "onHand": r["stock_on_hand"], "reserved": r["stock_reserved"],
             "pendingReservation": int(r["pending"]),
             "available": max(0, r["stock_on_hand"] - r["stock_reserved"] - int(r["pending"]))} for r in rows]


async def _scheduled_jobs(conn: AsyncConnection) -> list[dict[str, Any]]:
    return [{
        "name": h.name,
        "schedule": h.schedule,
        "nextRunAt": _iso(h.next_run_at),
        "running": h.running,
        "lastStatus": h.last_run.status if h.last_run else None,
        "lastRunAt": _iso(h.last_run.started_at) if h.last_run else None,
        "lastResult": h.last_run.result if h.last_run else None,
        "lastError": h.last_run.error if h.last_run else None,
        "lastSuccessAt": _iso(h.last_success_at),
        "problems": h.problems,
    } for h in await jobs.ahealth(conn)]


def _percentile(values: list[float | None], p: int) -> float | None:
    clean = sorted(v for v in values if v is not None)
    if not clean:
        return None
    return clean[min(len(clean) - 1, max(0, -(-p * len(clean) // 100) - 1))]
