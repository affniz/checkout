"""HTTP API, admin endpoints and the dashboard."""

import dataclasses

import httpx
import pytest

from checkout.api import create_app
from checkout.scheduled import build_scheduler
from conftest import make_settings, order_body


async def test_place_and_read_an_order(api):
    res = await api.post("/orders", json=order_body(("MUG-001", 1)), headers={"Idempotency-Key": "api-order-1"})
    assert res.status_code == 201
    order = res.json()
    assert res.headers["location"] == f"/orders/{order['id']}"
    assert [j["type"] for j in order["jobs"]] == [
        "reserve_stock", "send_confirmation_email", "notify_warehouse", "sync_billing"]

    again = await api.post("/orders", json=order_body(("MUG-001", 1)), headers={"Idempotency-Key": "api-order-1"})
    assert again.status_code == 200
    assert again.headers["idempotent-replayed"] == "true"
    assert again.content == res.content  # the first response, byte for byte

    reused = await api.post("/orders", json=order_body(("MUG-001", 2)), headers={"Idempotency-Key": "api-order-1"})
    assert reused.status_code == 422 and reused.json()["error"]["code"] == "idempotency_key_reused"

    read = await api.get(f"/orders/{order['id']}")
    assert read.status_code == 200 and read.json()["id"] == order["id"]
    missing = await api.get("/orders/ord_missing")
    assert missing.status_code == 404 and missing.json()["error"]["code"] == "not_found"


@pytest.mark.parametrize("kwargs, status, code", [
    ({"content": b'{"x":1}', "headers": {"content-type": "text/plain"}}, 415, "unsupported_media_type"),
    ({"content": b"{not json", "headers": {"content-type": "application/json"}}, 400, "invalid_json"),
    ({"json": [], "headers": {}}, 400, "invalid_body"),
    ({"json": order_body(("MUG-001", 1)), "headers": {"Idempotency-Key": "k" * 256}}, 400, "invalid_idempotency_key"),
    ({"json": order_body(("LAMP-001", 2)), "headers": {}}, 409, "insufficient_stock"),
    ({"content": b'{"a":"' + b"x" * 110_000 + b'"}', "headers": {"content-type": "application/json"}},
     413, "payload_too_large"),
])
async def test_bad_requests(api, kwargs, status, code):
    res = await api.post("/orders", **kwargs)
    assert res.status_code == status, res.text
    assert res.json()["error"]["code"] == code


async def test_products(api):
    products = (await api.get("/products")).json()["products"]
    assert {p["sku"]: p["available"] for p in products} == {
        "LAMP-001": 1, "MUG-001": 50, "POSTER-001": 5, "TEE-001": 20}


async def test_stats_after_a_run(api, runtime, run_until_idle):
    await build_scheduler(runtime.pool).register()
    await api.post("/orders", json=order_body(("MUG-001", 1)))
    await run_until_idle()
    stats = (await api.get("/admin/stats", params={"window": "15m"})).json()

    assert stats["orders"]["placed"] == 1
    assert stats["orders"]["byStatus"] == {"processing": 0, "completed": 1, "needs_attention": 0}
    assert stats["orders"]["timeToCompleteMs"]["p50"] is not None
    assert stats["attempts"]["totals"] == {"succeeded": 4, "retry": 0, "dead": 0}
    assert stats["backlog"]["total"] == 0
    assert {p["type"]: p["done"] for p in stats["pipeline"]} == {
        "reserve_stock": 1, "send_confirmation_email": 1, "notify_warehouse": 1, "sync_billing": 1}
    assert len(stats["workers"]) == 1 and stats["workers"][0]["attempts"] == 4
    assert stats["recentOrders"][0]["status"] == "completed"
    assert stats["deadJobs"] == [] and stats["deadJobsTotal"] == 0
    assert {j["name"] for j in stats["scheduledJobs"]} == {
        "pgbaton_maintenance", "prune_delivery_history", "orders_needing_attention"}

    assert (await api.get("/admin/stats", params={"window": "7d"})).status_code == 400


async def test_run_a_scheduled_job_now(api, runtime):
    await build_scheduler(runtime.pool).register()
    assert (await api.post("/admin/scheduled/orders_needing_attention/run")).status_code == 202
    assert (await api.post("/admin/scheduled/nope/run")).status_code == 404


async def test_admin_token(runtime):
    secured = dataclasses.replace(runtime, settings=make_settings(admin_token="s3cret-token"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(secured)),
                                 base_url="http://api.test") as client:
        assert (await client.get("/admin/stats")).status_code == 401
        assert (await client.get("/admin/stats", headers={"Authorization": "Bearer wrong"})).status_code == 401
        assert (await client.get("/admin/stats", headers={"Authorization": "Bearer s3cret-token"})).status_code == 200
        assert (await client.post("/admin/products/MUG-001/restock", json={"quantity": 1})).status_code == 401
        assert (await client.post("/admin/jobs/1/retry")).status_code == 401
        # The dashboard page itself is static; the data behind it needs the token.
        assert (await client.get("/dashboard")).status_code == 200


async def test_dashboard_is_served(api):
    page = await api.get("/dashboard")
    assert page.status_code == 200
    assert "text/html" in page.headers["content-type"]
    assert "default-src 'self'" in page.headers["content-security-policy"]
    for path in ("/dashboard/app.js", "/dashboard/styles.css"):
        assert (await api.get(path)).status_code == 200


async def test_admin_validation(api):
    assert (await api.post("/admin/products/MUG-001/restock", json={"quantity": 0})).status_code == 400
    assert (await api.post("/admin/products/NOPE/restock", json={"quantity": 1})).status_code == 404
    assert (await api.get("/admin/jobs", params={"status": "bogus"})).status_code == 400


async def test_job_dots_follow_the_order_not_the_lagging_outbox(api, runtime):
    # pgbaton marks a message delivered once its whole batch finishes; the order's own
    # record of the side effect comes first, and the dashboard follows that.
    order = (await api.post("/orders", json=order_body(("MUG-001", 1)))).json()
    async with runtime.pool.connection() as conn:
        await conn.execute("UPDATE orders SET email_message_id = 'msg_1' WHERE public_id = %s", (order["id"],))
    shown = (await api.get("/admin/stats")).json()["recentOrders"][0]
    assert {j["type"]: j["status"] for j in shown["jobs"]} == {
        "reserve_stock": "pending", "send_confirmation_email": "done",
        "notify_warehouse": "pending", "sync_billing": "pending"}
