"""Taking payment, and releasing stock: a declined card cancels the order, gives its
stock back and tells the customer; an operator can cancel an order the warehouse
doesn't have yet, and refund a paid one; a paid order ships."""

from checkout.orders import AFTER_PAYMENT, place_order
from conftest import order_body, outbox_idle, query, running_workers, scalar, wait_until
from test_worker import attempt_outcomes, jobs_by_type, read_order, retry, stock


async def failed_messages(runtime):
    return await scalar(runtime, "SELECT count(*) FROM pgbaton.outbox WHERE status = 'failed'")


async def test_a_declined_card_cancels_the_order_and_releases_its_stock(runtime, fake, run_until_idle):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 2), payment_method="pm_card_insufficient_funds"))
    await run_until_idle()

    cancelled = await read_order(runtime, order["id"])
    assert cancelled["status"] == "cancelled" and cancelled["cancelReason"] == "payment_declined"
    assert cancelled["cancelledAt"] and cancelled["completedAt"] is None
    assert cancelled["payment"]["status"] == "declined"
    assert cancelled["payment"]["error"].startswith("insufficient_funds:")
    assert {j["type"]: j["status"] for j in cancelled["jobs"]} == {
        "reserve_stock": "delivered", "take_payment": "declined", "send_confirmation_email": "skipped",
        "notify_warehouse": "skipped", "sync_billing": "skipped", "send_payment_declined_email": "delivered"}
    # No money taken, nothing confirmed, shipped or billed, and nothing for an operator to do.
    assert fake.payments == fake.shipments == fake.invoices == []

    # The customer is told, once.
    assert len(fake.emails) == 1
    email = fake.emails[0]
    assert email["to"] == "buyer@example.com"
    assert email["subject"] == f"Payment declined for order {order['id']}"
    assert "Nothing was charged" in email["text"] and "$24.00" in email["text"]
    assert cancelled["emailMessageId"] is None
    assert await failed_messages(runtime) == 0
    assert await attempt_outcomes(runtime, cancelled["jobs"][1]["id"]) == ["succeeded"]  # one call, no retries
    assert await scalar(runtime, "SELECT decline_email_id FROM orders WHERE public_id = %s",
                        (order["id"],)) == email["messageId"]

    # The stock is back: all 50 mugs can be sold again.
    assert cancelled["stock"]["status"] == "released"
    assert await stock(runtime, "MUG-001") == (50, 0)
    assert await scalar(runtime, "SELECT count(*) FROM stock_reservations") == 0
    again, _ = await place_order(runtime.pool, order_body(("MUG-001", 50)))
    assert again["status"] == "processing"


async def test_payment_is_taken_once_however_often_it_is_retried(runtime, fake, run_until_idle):
    # The provider takes the payment and then fails (500), then hangs past our timeout.
    fake.inject_fault("payments", "error_after")
    fake.inject_fault("payments", "timeout")
    order, _ = await place_order(runtime.pool, order_body(("TEE-001", 1)))
    await run_until_idle()

    payment = (await jobs_by_type(runtime, order["id"]))["take_payment"]
    assert (payment["status"], payment["attempts"]) == ("delivered", 3)
    assert await attempt_outcomes(runtime, payment["id"]) == ["retry", "retry", "succeeded"]
    assert len(fake.payments) == 1
    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed" and done["payment"]["paymentId"] == fake.payments[0]["paymentId"]


async def test_payment_api_down_then_retried_by_an_operator(runtime, fake, api, run_until_idle):
    fake.inject_fault("payments", "error_before", count=3)  # every attempt the retry policy allows
    order, _ = await place_order(runtime.pool, order_body(("TEE-001", 1)))
    await run_until_idle()

    stuck = await read_order(runtime, order["id"])
    assert stuck["status"] == "needs_attention"
    assert stuck["payment"]["status"] == "failed" and "503" in stuck["payment"]["error"]
    jobs = {j["type"]: j for j in stuck["jobs"]}
    assert jobs["reserve_stock"]["status"] == "delivered"
    assert [jobs[t]["status"] for t in ("take_payment", "send_confirmation_email", "notify_warehouse",
                                         "sync_billing")] == ["failed"] * 4
    assert "payment was not taken" in jobs["notify_warehouse"]["lastError"]
    assert fake.payments == fake.emails == fake.shipments == fake.invoices == []
    assert await stock(runtime, "TEE-001") == (20, 1)  # still held for the customer

    retried = await retry(api, jobs["take_payment"]["id"])
    assert len(retried) == 4
    assert (await read_order(runtime, order["id"]))["payment"]["status"] == "pending"
    await run_until_idle()

    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed" and done["payment"]["status"] == "paid"
    assert len(fake.payments) == len(fake.emails) == len(fake.shipments) == len(fake.invoices) == 1
    assert await stock(runtime, "TEE-001") == (19, 0)


async def test_an_operator_cancels_an_order_that_could_not_be_paid(runtime, fake, api, run_until_idle):
    fake.inject_fault("payments", "error_before", count=3)
    order, _ = await place_order(runtime.pool, order_body(("POSTER-001", 3)))
    await run_until_idle()
    assert await stock(runtime, "POSTER-001") == (5, 3)

    res = await api.post(f"/admin/orders/{order['id']}/cancel")
    assert res.status_code == 200, res.text
    cancelled = res.json()
    assert cancelled["status"] == "cancelled" and cancelled["cancelReason"] == "cancelled_by_operator"
    assert cancelled["stock"]["status"] == "released"
    assert await stock(runtime, "POSTER-001") == (5, 0)

    # Its failed messages get one more attempt, find the order cancelled and do nothing.
    await run_until_idle()
    assert await failed_messages(runtime) == 0
    after = await read_order(runtime, order["id"])
    assert {j["type"]: j["status"] for j in after["jobs"]} == {
        "reserve_stock": "delivered", "take_payment": "skipped", "send_confirmation_email": "skipped",
        "notify_warehouse": "skipped", "sync_billing": "skipped"}
    assert fake.payments == fake.emails == fake.shipments == fake.invoices == []
    assert await stock(runtime, "POSTER-001") == (5, 0)

    again = await api.post(f"/admin/orders/{order['id']}/cancel")  # cancelling twice is fine
    assert again.status_code == 200 and again.json()["cancelledAt"] == cancelled["cancelledAt"]


async def test_cancel_rules(runtime, api, run_until_idle):
    charging, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    res = await api.post(f"/admin/orders/{charging['id']}/cancel")
    assert res.status_code == 409 and res.json()["error"]["code"] == "payment_in_progress"

    await run_until_idle()
    res = await api.post(f"/admin/orders/{charging['id']}/cancel")
    assert res.status_code == 409 and res.json()["error"]["code"] == "with_warehouse"
    assert (await read_order(runtime, charging["id"]))["status"] == "completed"

    assert (await api.post("/admin/orders/ord_nope/cancel")).status_code == 404


async def test_an_order_cancelled_for_lack_of_stock_frees_its_claim(runtime, fake, api, run_until_idle):
    # Its reservation failed, so it holds no stock, but its quantities still counted as
    # promised. Cancelling it drops that claim.
    order, _ = await place_order(runtime.pool, order_body(("LAMP-001", 1)))
    async with runtime.pool.connection() as conn:
        await conn.execute("UPDATE products SET stock_on_hand = 0 WHERE sku = 'LAMP-001'")
    await run_until_idle()
    assert (await read_order(runtime, order["id"]))["stock"]["status"] == "failed"

    assert (await api.post(f"/admin/orders/{order['id']}/cancel")).status_code == 200
    await run_until_idle()
    assert await failed_messages(runtime) == 0
    await api.post("/admin/products/LAMP-001/restock", json={"quantity": 1})
    assert (await api.post("/orders", json=order_body(("LAMP-001", 1)))).status_code == 201


async def test_orders_placed_before_payments_still_complete(runtime, fake, run_until_idle):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    async with runtime.pool.connection() as conn:  # as the migration leaves an older order
        await conn.execute("UPDATE orders SET payment_status = 'not_required', payment_method = NULL"
                           " WHERE public_id = %s", (order["id"],))
    await run_until_idle()

    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed" and done["payment"]["status"] == "not_required"
    assert fake.payments == [] and len(fake.shipments) == 1


async def test_stats_count_cancelled_orders(api, runtime, run_until_idle):
    await api.post("/orders", json=order_body(("MUG-001", 1), payment_method="pm_card_declined"))
    await api.post("/orders", json=order_body(("MUG-001", 2)))
    await run_until_idle()
    stats = (await api.get("/admin/stats")).json()

    assert stats["orders"]["byStatus"] == {"processing": 0, "completed": 1, "needs_attention": 0, "cancelled": 1}
    assert stats["orders"]["revenueCents"] == 2400  # only the paid order
    by_type = {p["type"]: p for p in stats["pipeline"]}
    assert (by_type["take_payment"]["done"], by_type["take_payment"]["cancelled"]) == (1, 1)
    assert (by_type["sync_billing"]["done"], by_type["sync_billing"]["cancelled"]) == (1, 1)
    assert by_type["reserve_stock"]["done"] == 2
    declined = next(o for o in stats["recentOrders"] if o["status"] == "cancelled")
    assert declined["cancelReason"] == "payment_declined"
    assert [j["status"] for j in declined["jobs"]] == ["done", "declined", "cancelled", "cancelled", "cancelled",
                                                       "done"]
    assert by_type["send_payment_declined_email"]["done"] == 1 and by_type["refund_payment"]["done"] == 0
    assert stats["deadJobsTotal"] == 0
    rows = await query(runtime, "SELECT DISTINCT outcome FROM delivery_attempts")
    assert {r["outcome"] for r in rows} == {"succeeded"}


# ---------------------------------------------------------------- refunds


async def refund(api, order_id, status=202):
    res = await api.post(f"/admin/orders/{order_id}/refund")
    assert res.status_code == status, res.text
    return res.json()


async def test_refund_a_completed_order(runtime, fake, api, run_until_idle):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 2), ("TEE-001", 1)))
    await run_until_idle()
    assert await stock(runtime, "MUG-001") == (48, 0)

    requested = await refund(api, order["id"])
    assert requested["payment"]["status"] == "refunding"
    assert requested["jobs"][-1]["type"] == "refund_payment" and requested["jobs"][-1]["status"] == "pending"
    await refund(api, order["id"])  # asking again changes nothing
    assert await scalar(runtime, "SELECT count(*) FROM pgbaton.outbox WHERE destination = 'refund_payment'") == 1
    await run_until_idle()

    refunded = await read_order(runtime, order["id"])
    assert refunded["payment"]["status"] == "refunded" and refunded["payment"]["refundedAt"]
    assert fake.refunds == [{"refundId": refunded["payment"]["refundId"], "paymentId": fake.payments[0]["paymentId"],
                             "amountCents": 4900, "status": "succeeded"}]
    # Money back only: the order is still done, and the goods stay shipped.
    assert refunded["status"] == "completed"
    assert await stock(runtime, "MUG-001") == (48, 0)

    stats = (await api.get("/admin/stats")).json()
    assert stats["orders"]["revenueCents"] == 0
    assert stats["recentOrders"][0]["paymentStatus"] == "refunded"
    assert stats["recentOrders"][0]["jobs"][-1] == {"type": "refund_payment", "status": "done", "attempts": 1}


async def test_a_refund_is_made_once_however_often_it_is_retried(runtime, fake, api, run_until_idle):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    await run_until_idle()
    fake.inject_fault("refunds", "error_after")  # refunded, then 500
    fake.inject_fault("refunds", "timeout")
    await refund(api, order["id"])
    await run_until_idle()

    job = (await jobs_by_type(runtime, order["id"]))["refund_payment"]
    assert await attempt_outcomes(runtime, job["id"]) == ["retry", "retry", "succeeded"]
    assert len(fake.refunds) == 1
    assert (await read_order(runtime, order["id"]))["payment"]["status"] == "refunded"


async def test_a_failed_refund_needs_attention(runtime, fake, api, run_until_idle):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    await run_until_idle()
    fake.inject_fault("refunds", "error_before", count=3)
    await refund(api, order["id"])
    await run_until_idle()

    stuck = await read_order(runtime, order["id"])
    assert stuck["status"] == "needs_attention" and stuck["payment"]["status"] == "refunding"
    job = (await jobs_by_type(runtime, order["id"]))["refund_payment"]
    assert job["status"] == "failed" and fake.refunds == []

    await retry(api, job["id"])
    await run_until_idle()
    done = await read_order(runtime, order["id"])
    assert done["status"] == "completed" and done["payment"]["status"] == "refunded"
    assert len(fake.refunds) == 1


async def test_refund_rules(runtime, api, run_until_idle):
    unpaid, _ = await place_order(runtime.pool, order_body(("MUG-001", 1)))
    res = await api.post(f"/admin/orders/{unpaid['id']}/refund")
    assert res.status_code == 409 and res.json()["error"]["code"] == "not_paid"
    declined, _ = await place_order(runtime.pool, order_body(("MUG-001", 1), payment_method="pm_card_declined"))
    await run_until_idle()
    res = await api.post(f"/admin/orders/{declined['id']}/refund")
    assert res.status_code == 409 and res.json()["error"]["code"] == "not_paid"
    assert (await api.post("/admin/orders/ord_nope/refund")).status_code == 404


async def test_cancelling_a_paid_order_refunds_it(runtime, fake, api, services_http):
    # Paid, but the warehouse hasn't been asked yet: hold back the jobs after payment.
    order, _ = await place_order(runtime.pool, order_body(("POSTER-001", 2)))
    hold = "UPDATE pgbaton.outbox SET next_attempt_at = now() + %s::interval WHERE key = %s AND destination = ANY(%s)"
    async with runtime.pool.connection() as conn:
        await conn.execute(hold, ("1 hour", order["id"], AFTER_PAYMENT))

    async def paid():
        return (await read_order(runtime, order["id"]))["payment"]["status"] == "paid"

    async with running_workers(runtime, services_http):
        await wait_until(paid)
        assert await stock(runtime, "POSTER-001") == (5, 2)

        res = await api.post(f"/admin/orders/{order['id']}/cancel")
        assert res.status_code == 200, res.text
        cancelled = res.json()
        assert cancelled["status"] == "cancelled" and cancelled["payment"]["status"] == "refunding"
        assert await stock(runtime, "POSTER-001") == (5, 0)

        async with runtime.pool.connection() as conn:  # let the held jobs run: they find it cancelled
            await conn.execute(hold, ("0 seconds", order["id"], AFTER_PAYMENT))
        await wait_until(lambda: outbox_idle(runtime))

    done = await read_order(runtime, order["id"])
    assert done["status"] == "cancelled" and done["payment"]["status"] == "refunded"
    assert {j["type"]: j["status"] for j in done["jobs"]} == {
        "reserve_stock": "delivered", "take_payment": "delivered", "send_confirmation_email": "skipped",
        "notify_warehouse": "skipped", "sync_billing": "skipped", "refund_payment": "delivered"}
    assert len(fake.payments) == len(fake.refunds) == 1 and fake.refunds[0]["amountCents"] == 1800
    assert fake.emails == fake.shipments == fake.invoices == []
    assert await stock(runtime, "POSTER-001") == (5, 0)
