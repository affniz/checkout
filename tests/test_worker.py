"""The PgRelay worker running the order jobs against the fake services."""

import pytest
from sqlalchemy import select, text, update

from pgrelay.errors import PermanentJobError, RetryableJobError

from checkout.jobs import reserve_stock_for_order, wait_for_reservation
from checkout.models import Product
from checkout.orders import get_order, place_order
from conftest import order_body, running_worker, wait_until


async def read_order(runtime, order_id):
    async with runtime.session_factory() as session:
        return await get_order(session, order_id)


async def jobs_by_name(runtime, order_id):
    order = await read_order(runtime, order_id)
    return {j["type"]: j for j in order["jobs"]}


async def product(runtime, sku):
    async with runtime.session_factory() as session:
        return await session.scalar(select(Product).where(Product.sku == sku))


async def set_stock(runtime, sku, on_hand):
    async with runtime.session_factory() as session, session.begin():
        await session.execute(update(Product).where(Product.sku == sku).values(stock_on_hand=on_hand))


async def replay(api, job_id):
    res = await api.post(f"/admin/jobs/{job_id}/retry")
    assert res.status_code == 202, res.text
    return res.json()


async def test_an_order_runs_to_completion(runtime, fake, run_until_idle):
    order, _ = await place_order(runtime.session_factory, runtime.relay,
                                 order_body(("MUG-001", 2), ("TEE-001", 1)))
    await run_until_idle()

    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed"
    assert done["stock"]["status"] == "reserved"
    assert {j["status"] for j in done["jobs"]} == {"succeeded"}
    assert {j["attempts"] for j in done["jobs"]} == {1}
    assert done["emailMessageId"] and done["warehouseShipmentId"] and done["billingInvoiceId"]

    assert len(fake.emails) == len(fake.shipments) == len(fake.invoices) == 1
    assert fake.emails[0]["to"] == "buyer@example.com"
    assert fake.invoices[0]["totalCents"] == 4900
    assert (await product(runtime, "MUG-001")).stock_reserved == 2

    async with runtime.session_factory() as session:
        attempts = await session.scalar(text("SELECT count(*) FROM pgrelay_attempt WHERE status = 'succeeded'"))
    assert attempts == 4


async def test_transient_billing_failures_still_produce_one_invoice(runtime, fake, run_until_idle):
    # The billing API creates the invoice and then fails (500), then hangs past
    # our timeout: both attempts are retried with the same Idempotency-Key.
    fake.inject_fault("billing", "error_after")
    fake.inject_fault("billing", "timeout")
    order, _ = await place_order(runtime.session_factory, runtime.relay, order_body(("MUG-001", 1)))
    await run_until_idle()

    jobs = await jobs_by_name(runtime, order["id"])
    assert jobs["sync_billing"]["status"] == "succeeded"
    assert jobs["sync_billing"]["attempts"] == 3
    assert len(fake.invoices) == 1
    assert (await read_order(runtime, order["id"]))["billingInvoiceId"] == fake.invoices[0]["invoiceId"]


async def test_a_rejected_request_is_dead_lettered_at_once(runtime, fake, run_until_idle):
    fake.inject_fault("email", "reject")  # 400: retrying can't help
    order, _ = await place_order(runtime.session_factory, runtime.relay, order_body(("MUG-001", 1)))
    await run_until_idle()

    jobs = await jobs_by_name(runtime, order["id"])
    assert jobs["send_confirmation_email"]["status"] == "dead_letter"
    assert jobs["send_confirmation_email"]["attempts"] == 1
    assert "PermanentJobError" in jobs["send_confirmation_email"]["lastError"]
    assert jobs["notify_warehouse"]["status"] == jobs["sync_billing"]["status"] == "succeeded"
    assert (await read_order(runtime, order["id"]))["status"] == "needs_attention"


async def test_exhausted_retries_dead_letter_and_a_replay_completes(runtime, fake, api, run_until_idle):
    fake.inject_fault("warehouse", "error_before", count=2)
    order, _ = await place_order(runtime.session_factory, runtime.relay, order_body(("TEE-001", 1)),
                                 max_attempts=2)
    await run_until_idle()

    dead = (await jobs_by_name(runtime, order["id"]))["notify_warehouse"]
    assert (dead["status"], dead["attempts"]) == ("dead_letter", 2)
    assert fake.shipments == []

    listed = (await api.get("/admin/jobs", params={"status": "dead"})).json()["jobs"]
    assert [j["id"] for j in listed] == [dead["id"]]

    replayed = await replay(api, dead["id"])
    assert replayed["replayOf"] == dead["id"]
    # A double click replays once: PgRelay keys the replay on the source job.
    assert (await replay(api, dead["id"]))["id"] == replayed["id"]
    await run_until_idle()

    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed"
    assert len(fake.shipments) == 1
    assert (await jobs_by_name(runtime, order["id"]))["notify_warehouse"]["id"] != dead["id"]


async def test_stock_gone_at_reservation_time_stops_the_order(runtime, fake, api, run_until_idle):
    order, _ = await place_order(runtime.session_factory, runtime.relay, order_body(("LAMP-001", 1)))
    await set_stock(runtime, "LAMP-001", 0)  # e.g. a stock count correction before the worker ran
    await run_until_idle()

    failed = await read_order(runtime, order["id"])
    assert failed["status"] == "needs_attention"
    assert failed["stock"]["status"] == "failed"
    assert "LAMP-001" in failed["stock"]["error"]
    assert {j["status"] for j in failed["jobs"]} == {"dead_letter"}
    # Nothing was confirmed, shipped or billed for stock we don't have.
    assert fake.emails == fake.shipments == fake.invoices == []

    res = await api.post("/admin/products/LAMP-001/restock", json={"quantity": 1})
    assert res.json() == {"sku": "LAMP-001", "stockOnHand": 1, "stockReserved": 0}
    for job in failed["jobs"]:
        await replay(api, job["id"])
    await run_until_idle()

    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed"
    assert done["stock"]["status"] == "reserved"
    assert len(fake.emails) == len(fake.shipments) == len(fake.invoices) == 1


async def test_reservation_is_all_or_nothing(runtime):
    order, _ = await place_order(runtime.session_factory, runtime.relay,
                                 order_body(("MUG-001", 2), ("POSTER-001", 5)))
    await set_stock(runtime, "POSTER-001", 4)
    with pytest.raises(PermanentJobError, match="POSTER-001"):
        await reserve_stock_for_order(runtime.session_factory, order["id"])
    assert (await product(runtime, "MUG-001")).stock_reserved == 0
    async with runtime.session_factory() as session:
        assert await session.scalar(text("SELECT count(*) FROM stock_reservations")) == 0


async def test_reservation_is_idempotent(runtime):
    order, _ = await place_order(runtime.session_factory, runtime.relay, order_body(("MUG-001", 3)))
    await reserve_stock_for_order(runtime.session_factory, order["id"])
    await reserve_stock_for_order(runtime.session_factory, order["id"])  # a redelivered job
    assert (await product(runtime, "MUG-001")).stock_reserved == 3


async def test_dependent_jobs_wait_for_the_reservation(runtime):
    order, _ = await place_order(runtime.session_factory, runtime.relay, order_body(("MUG-001", 1)))
    # reserve_stock is still pending: wait, then hand the attempt back for a retry.
    with pytest.raises(RetryableJobError):
        await wait_for_reservation(runtime.session_factory, order["id"], 0.2)

    await reserve_stock_for_order(runtime.session_factory, order["id"])
    found, items = await wait_for_reservation(runtime.session_factory, order["id"], 0.2)
    assert found.public_id == order["id"] and [i.sku for i in items] == ["MUG-001"]


async def test_two_workers_never_run_a_job_twice(runtime, fake, services_http):
    orders = [
        (await place_order(runtime.session_factory, runtime.relay, order_body(("MUG-001", 1), email=f"b{i}@example.com")))[0]
        for i in range(12)
    ]

    async def idle():
        async with runtime.session_factory() as session:
            return await session.scalar(text(
                "SELECT count(*) FROM pgrelay_job WHERE status IN ('pending', 'leased')")) == 0

    async with running_worker(runtime, services_http, count=2) as workers:
        await wait_until(idle, timeout=40)
        worker_ids = {w.worker_id for w in workers}

    async with runtime.session_factory() as session:
        per_job = (await session.execute(text(
            "SELECT job_id, count(*) AS n FROM pgrelay_attempt GROUP BY job_id"))).all()
        used = set((await session.scalars(text("SELECT DISTINCT worker_id FROM pgrelay_attempt"))).all())
    assert len(per_job) == 12 * 4
    assert {n for _, n in per_job} == {1}
    assert used <= worker_ids
    assert len(fake.emails) == 12
    assert {e["to"] for e in fake.emails} == {f"b{i}@example.com" for i in range(12)}
    for o in orders:
        assert (await read_order(runtime, o["id"]))["status"] == "completed"
    assert (await product(runtime, "MUG-001")).stock_reserved == 12
