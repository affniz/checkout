"""Scheduled jobs on pgbaton's Scheduler."""

from pgbaton import jobs

from checkout.scheduled import build_scheduler
from checkout.stats import get_stats
from conftest import query, scalar


def scheduler_with_alerts(runtime):
    alerts = []

    async def on_alert(run):
        alerts.append(run)

    return build_scheduler(runtime.pool, on_alert=on_alert), alerts


async def test_jobs_are_registered_and_run(runtime):
    scheduler, alerts = scheduler_with_alerts(runtime)
    await scheduler.register()
    assert set(scheduler.jobs) == {"pgbaton_maintenance", "prune_delivery_history", "orders_needing_attention"}
    for job in scheduler.jobs.values():
        run = await scheduler.run_job(job)
        assert run.status == "succeeded", (job.name, run.error)
    assert alerts == []
    assert await scalar(runtime, "SELECT count(*) FROM pgbaton.job_runs WHERE status = 'succeeded'") == 3


async def test_failed_deliveries_raise_an_alert(runtime):
    scheduler, alerts = scheduler_with_alerts(runtime)
    await scheduler.register()
    async with runtime.pool.connection() as conn:
        await conn.execute("INSERT INTO pgbaton.outbox (destination, topic, key, payload, status, attempts)"
                           " VALUES ('sync_billing', 'order.placed', 'ord_x', '{}', 'failed', 3)")
    job = scheduler.jobs["orders_needing_attention"]
    run = await scheduler.run_job(job)
    assert run.status == "warning" and "1 order(s)" in run.error
    assert [a.job for a in alerts] == ["orders_needing_attention"]

    await scheduler.run_job(job)  # still failing: no second alert until it recovers
    assert len(alerts) == 1

    async with runtime.pool.connection() as conn:
        health = {h.name: h for h in await jobs.ahealth(conn)}
        stats = await get_stats(conn)
    assert health["orders_needing_attention"].problems
    shown = {j["name"]: j for j in stats["scheduledJobs"]}
    assert shown["orders_needing_attention"]["lastStatus"] == "warning"
    assert shown["orders_needing_attention"]["problems"]


async def test_old_delivery_history_is_pruned(runtime):
    async with runtime.pool.connection() as conn:
        await conn.execute("INSERT INTO delivery_attempts (message_id, destination, attempt, worker_id, started_at)"
                           " VALUES (1, 'reserve_stock', 1, 'w', now() - interval '8 days'),"
                           "        (2, 'reserve_stock', 1, 'w', now())")
        await conn.execute("INSERT INTO workers (id, hostname, pid, last_seen)"
                           " VALUES ('old', 'h', 1, now() - interval '2 days'), ('new', 'h', 2, now())")
    scheduler, _ = scheduler_with_alerts(runtime)
    run = await scheduler.run_job(scheduler.jobs["prune_delivery_history"])
    assert run.result == {"attempts": 1, "workers": 1}
    assert [r["message_id"] for r in await query(runtime, "SELECT message_id FROM delivery_attempts")] == [2]
