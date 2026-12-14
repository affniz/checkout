"""pgbaton's dispatcher delivering the order messages to the fake services."""

import pytest
from pgbaton import PermanentFailure

from checkout.handlers import (
    WaitingForPayment,
    WaitingForReservation,
    reserve_stock_for_order,
    wait_for_payment,
    wait_for_reservation,
)
from checkout.orders import get_order, place_order
from conftest import order_body, outbox_idle, query, running_workers, scalar, wait_until


async def read_order(runtime, order_id):
    async with runtime.pool.connection() as conn:
        return await get_order(conn, order_id)


async def jobs_by_type(runtime, order_id):
    return {j["type"]: j for j in (await read_order(runtime, order_id))["jobs"]}


async def reserved(runtime, sku):
    return await scalar(runtime, "SELECT stock_reserved FROM products WHERE sku = %s", (sku,))


async def stock(runtime, sku):
    row = (await query(runtime, "SELECT stock_on_hand, stock_reserved FROM products WHERE sku = %s", (sku,)))[0]
    return row["stock_on_hand"], row["stock_reserved"]


async def set_stock(runtime, sku, on_hand):
    async with runtime.pool.connection() as conn:
        await conn.execute("UPDATE products SET stock_on_hand = %s WHERE sku = %s", (on_hand, sku))


async def attempt_outcomes(runtime, message_id):
    rows = await query(runtime, "SELECT outcome FROM delivery_attempts WHERE message_id = %s ORDER BY id",
                       (message_id,))
    return [r["outcome"] for r in rows]


async def retry(api, message_id):
    res = await api.post(f"/admin/jobs/{message_id}/retry")
    assert res.status_code == 202, res.text
    return res.json()["retried"]


async def test_an_order_runs_to_completion(runtime, fake, run_until_idle):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 2), ("TEE-001", 1)))
    await run_until_idle()

    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed" and done["completedAt"]
    assert {j["status"] for j in done["jobs"]} == {"delivered"}
    assert {j["attempts"] for j in done["jobs"]} == {1}
    assert done["emailMessageId"] and done["warehouseShipmentId"] and done["billingInvoiceId"]

    assert len(fake.payments) == len(fake.emails) == len(fake.shipments) == len(fake.invoices) == 1
    assert fake.payments[0]["amountCents"] == 4900 and fake.payments[0]["orderRef"] == order["id"]
    assert done["payment"] == {"status": "paid", "method": "pm_card_visa", "paymentId": fake.payments[0]["paymentId"],
                               "error": None, "refundId": None, "refundedAt": None}
    assert fake.emails[0]["to"] == "buyer@example.com"
    assert fake.invoices[0]["totalCents"] == 4900
    # The warehouse has the units now: they're off stock on hand, and no longer reserved.
    assert done["stock"]["status"] == "shipped"
    assert await stock(runtime, "MUG-001") == (48, 0)
    assert await stock(runtime, "TEE-001") == (19, 0)
    assert await scalar(runtime, "SELECT count(*) FROM stock_reservations") == 0
    assert await scalar(runtime, "SELECT count(*) FROM delivery_attempts WHERE outcome = 'succeeded'") == 5
    assert await scalar(runtime, "SELECT count(*) FROM workers") == 1


async def test_transient_billing_failures_still_produce_one_invoice(runtime, fake, run_until_idle):
    # The billing API creates the invoice and then fails (500), then hangs past our
    # timeout. Both deliveries are retried with the same Idempotency-Key.
    fake.inject_fault("billing", "error_after")
    fake.inject_fault("billing", "timeout")
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    await run_until_idle()

    billing = (await jobs_by_type(runtime, order["id"]))["sync_billing"]
    assert (billing["status"], billing["attempts"]) == ("delivered", 3)
    assert await attempt_outcomes(runtime, billing["id"]) == ["retry", "retry", "succeeded"]
    assert len(fake.invoices) == 1
    assert (await read_order(runtime, order["id"]))["billingInvoiceId"] == fake.invoices[0]["invoiceId"]


async def test_a_slow_send_does_not_hold_up_the_others(runtime, fake, run_until_idle):
    # The billing call hangs until the HTTP timeout (1 s). The order's other messages are
    # recorded as delivered while it hangs, not when it gives up.
    fake.inject_fault("billing", "timeout")
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    await run_until_idle()

    rows = await query(runtime, """
        SELECT o.destination, o.delivered_at, a.finished_at
          FROM pgbaton.outbox o JOIN delivery_attempts a ON a.message_id = o.id AND a.attempt = 1
         WHERE o.key = %s
    """, (order["id"],))
    by_type = {r["destination"]: r for r in rows}
    billing_gave_up = by_type["sync_billing"]["finished_at"]
    for name in ("reserve_stock", "send_confirmation_email", "notify_warehouse"):
        assert by_type[name]["delivered_at"] < billing_gave_up, name
        assert by_type[name]["finished_at"] < billing_gave_up, name
    assert await attempt_outcomes(runtime, (await jobs_by_type(runtime, order["id"]))["sync_billing"]["id"]) \
        == ["retry", "succeeded"]


async def test_a_rejected_request_fails_at_once(runtime, fake, run_until_idle):
    fake.inject_fault("email", "reject")  # 400: retrying can't help
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    await run_until_idle()

    jobs = await jobs_by_type(runtime, order["id"])
    email = jobs["send_confirmation_email"]
    assert (email["status"], email["attempts"]) == ("failed", 1)
    assert "PermanentFailure" in email["lastError"]
    assert await attempt_outcomes(runtime, email["id"]) == ["dead"]
    assert jobs["notify_warehouse"]["status"] == jobs["sync_billing"]["status"] == "delivered"
    assert (await read_order(runtime, order["id"]))["status"] == "needs_attention"


async def test_out_of_attempts_then_retried_by_an_operator(runtime, fake, api, run_until_idle):
    fake.inject_fault("warehouse", "error_before", count=3)
    order, _ = await place_order(runtime.pool, order_body(("TEE-001", 1)))
    await run_until_idle()

    failed = (await jobs_by_type(runtime, order["id"]))["notify_warehouse"]
    assert (failed["status"], failed["attempts"]) == ("failed", 3)
    assert await attempt_outcomes(runtime, failed["id"]) == ["retry", "retry", "dead"]
    assert fake.shipments == []
    listed = (await api.get("/admin/jobs", params={"status": "dead"})).json()["jobs"]
    assert [j["id"] for j in listed] == [failed["id"]]

    assert await retry(api, failed["id"]) == [failed["id"]]  # the same message, a fresh round
    second = await api.post(f"/admin/jobs/{failed['id']}/retry")
    assert second.status_code == 409 and second.json()["error"]["code"] == "not_failed"
    await run_until_idle()

    assert (await read_order(runtime, order["id"]))["status"] == "completed"
    assert len(fake.shipments) == 1


async def test_stock_gone_at_reservation_time_stops_the_order(runtime, fake, api, run_until_idle):
    order, _ = await place_order(runtime.pool, order_body(("LAMP-001", 1)))
    await set_stock(runtime, "LAMP-001", 0)  # e.g. a stock count correction before the worker ran
    await run_until_idle()

    failed = await read_order(runtime, order["id"])
    assert failed["status"] == "needs_attention"
    assert failed["stock"]["status"] == "failed" and "LAMP-001" in failed["stock"]["error"]
    assert {j["status"] for j in failed["jobs"]} == {"failed"}
    assert {j["attempts"] for j in failed["jobs"]} == {1}  # no pointless retries
    # Nothing was charged, confirmed, shipped or billed for stock we don't have.
    assert fake.payments == fake.emails == fake.shipments == fake.invoices == []

    res = await api.post("/admin/products/LAMP-001/restock", json={"quantity": 1})
    assert res.json() == {"sku": "LAMP-001", "stockOnHand": 1, "stockReserved": 0}
    # Retrying any of the order's messages retries all of them, the reservation too.
    assert sorted(await retry(api, failed["jobs"][2]["id"])) == sorted(j["id"] for j in failed["jobs"])
    assert (await read_order(runtime, order["id"]))["stock"]["status"] == "pending"
    await run_until_idle()

    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed" and done["stock"]["status"] == "shipped"
    assert len(fake.payments) == len(fake.emails) == len(fake.shipments) == len(fake.invoices) == 1
    assert await stock(runtime, "LAMP-001") == (0, 0)


async def test_retry_rules(api, runtime):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    pending = order["jobs"][0]["id"]
    res = await api.post(f"/admin/jobs/{pending}/retry")
    assert res.status_code == 409 and res.json()["error"]["code"] == "not_failed"
    assert (await api.post("/admin/jobs/999999/retry")).status_code == 404
    assert (await api.post("/admin/jobs/not-a-number/retry")).status_code == 404


async def test_reservation_is_all_or_nothing(runtime):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 2), ("POSTER-001", 5)))
    await set_stock(runtime, "POSTER-001", 4)
    with pytest.raises(PermanentFailure, match="POSTER-001"):
        await reserve_stock_for_order(runtime.pool, order["id"])
    assert await reserved(runtime, "MUG-001") == 0
    assert await scalar(runtime, "SELECT count(*) FROM stock_reservations") == 0


async def test_reservation_is_idempotent(runtime):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 3)))
    await reserve_stock_for_order(runtime.pool, order["id"])
    await reserve_stock_for_order(runtime.pool, order["id"])  # a redelivered message
    assert await reserved(runtime, "MUG-001") == 3


async def test_jobs_wait_for_the_reservation_and_the_payment(runtime):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    with pytest.raises(WaitingForReservation):  # not reserved yet: retried later
        await wait_for_reservation(runtime.pool, order["id"], 0.2)
    await reserve_stock_for_order(runtime.pool, order["id"])
    assert (await wait_for_reservation(runtime.pool, order["id"], 0.2))["public_id"] == order["id"]

    with pytest.raises(WaitingForPayment):  # reserved, not paid yet
        await wait_for_payment(runtime.pool, order["id"], 0.2)
    async with runtime.pool.connection() as conn:
        await conn.execute("UPDATE orders SET payment_status = 'paid' WHERE public_id = %s", (order["id"],))
    found, items = await wait_for_payment(runtime.pool, order["id"], 0.2)
    assert found["public_id"] == order["id"] and [i["sku"] for i in items] == ["MUG-001"]

    other, _ = await place_order(runtime.pool, order_body(("POSTER-001", 5)))
    await set_stock(runtime, "POSTER-001", 0)
    with pytest.raises(PermanentFailure):
        await reserve_stock_for_order(runtime.pool, other["id"])
    with pytest.raises(PermanentFailure, match="stock was not reserved"):
        await wait_for_reservation(runtime.pool, other["id"], 0.2)
    with pytest.raises(PermanentFailure, match="stock was not reserved"):
        await wait_for_payment(runtime.pool, other["id"], 0.2)


async def test_an_attempt_left_by_a_dead_worker_is_closed(runtime, run_until_idle):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    message = order["jobs"][0]["id"]
    async with runtime.pool.connection() as conn:  # as if a worker died mid-delivery
        await conn.execute("INSERT INTO delivery_attempts (message_id, destination, order_id, attempt, worker_id)"
                           " VALUES (%s, 'reserve_stock', %s, 1, 'gone')", (message, order["id"]))
    await run_until_idle()
    rows = await query(runtime, "SELECT worker_id, outcome, error FROM delivery_attempts WHERE message_id = %s"
                       " ORDER BY id", (message,))
    assert rows[0]["worker_id"] == "gone" and rows[0]["outcome"] == "retry" and "lease expired" in rows[0]["error"]
    assert rows[1]["outcome"] == "succeeded"


async def test_two_workers_never_deliver_a_message_twice(runtime, fake, services_http):
    orders = [(await place_order(runtime.pool, order_body(("MUG-001", 1), email=f"b{i}@example.com")))[0]
              for i in range(12)]
    async with running_workers(runtime, services_http, count=2) as workers:
        await wait_until(lambda: outbox_idle(runtime), timeout=40)
        worker_ids = {w.id for w in workers}

    per_message = await query(runtime, "SELECT message_id, count(*) AS n FROM delivery_attempts GROUP BY message_id")
    assert len(per_message) == 12 * 5
    assert {r["n"] for r in per_message} == {1}
    used = {r["worker_id"] for r in await query(runtime, "SELECT DISTINCT worker_id FROM delivery_attempts")}
    assert used <= worker_ids
    assert {e["to"] for e in fake.emails} == {f"b{i}@example.com" for i in range(12)}
    assert len(fake.emails) == len(fake.payments) == 12
    for o in orders:
        assert (await read_order(runtime, o["id"]))["status"] == "completed"
    assert await stock(runtime, "MUG-001") == (50 - 12, 0)
