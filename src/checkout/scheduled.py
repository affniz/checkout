"""Scheduled jobs, run by pgbaton's Scheduler in every worker process.

Each occurrence runs once however many workers there are, every run is recorded in
pgbaton.job_runs, and jobs.ahealth() reports problems for the dashboard.
"""

import logging
from datetime import timedelta

from pgbaton import Outcome, Scheduler, every, jobs
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

log = logging.getLogger("checkout.scheduled")


async def log_alert(run: jobs.JobRun) -> None:
    """Called on the first failed or warning run after a success. Hook email or chat
    notifications in here."""
    log.warning("ALERT: scheduled job %s %s: %s", run.job, run.status, run.error)


def build_scheduler(
    pool: AsyncConnectionPool, *, interval: float = 15.0, on_alert: jobs.AlertFn | None = log_alert
) -> Scheduler:
    scheduler = Scheduler(pool, interval=interval, on_alert=on_alert)

    # pgbaton's own housekeeping: delivered outbox messages after a week, idempotency keys
    # after a day (clients may retry a checkout for that long), run records after 30 days.
    scheduler.add(
        "pgbaton_maintenance",
        jobs.maintenance(outbox_after=timedelta(days=7), idempotency_keys_after=timedelta(days=1),
                         job_runs_after=timedelta(days=30)),
        every(hours=1),
    )
    scheduler.add("prune_delivery_history", prune_delivery_history, every(hours=1))
    scheduler.add("orders_needing_attention", orders_needing_attention, every(minutes=5))
    return scheduler


async def prune_delivery_history(conn: AsyncConnection) -> dict[str, int]:
    """Attempt records after a week, and workers not seen for a day."""
    attempts = await conn.execute(
        "DELETE FROM delivery_attempts WHERE started_at < now() - interval '7 days'")
    workers = await conn.execute("DELETE FROM workers WHERE last_seen < now() - interval '1 day'")
    return {"attempts": attempts.rowcount, "workers": workers.rowcount}


async def orders_needing_attention(conn: AsyncConnection) -> Outcome | dict[str, int]:
    """Warn (and so alert) while any order has a failed delivery. The dashboard shows the
    same, but this reaches someone when nobody is looking at it."""
    cur = await conn.execute(
        "SELECT count(DISTINCT key) AS orders, count(*) AS messages FROM pgbaton.outbox WHERE status = 'failed'"
    )
    row = await cur.fetchone()
    if row["orders"]:
        return Outcome.warning(
            f"{row['orders']} order(s) have {row['messages']} failed deliveries: retry them on the dashboard",
            orders=row["orders"], messages=row["messages"],
        )
    return {"orders": 0}
