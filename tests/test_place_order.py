"""Placing an order: one transaction writes the order and its five outbox messages, and
pgbaton's idempotency keys make repeats safe."""

import asyncio
import json

import psycopg
import pytest

from checkout.orders import JOB_NAMES, CheckoutError, place_order
from conftest import order_body, query, scalar


async def test_order_and_its_five_messages_are_written_together(runtime):
    order, replayed = await place_order(runtime.pool, order_body(("MUG-001", 2), ("TEE-001", 1)))
    assert not replayed
    assert order["status"] == "processing"
    assert order["totalCents"] == 2 * 1200 + 2500
    assert order["stock"] == {"status": "pending", "error": None}
    assert order["payment"] == {"status": "pending", "method": "pm_card_visa", "paymentId": None, "error": None,
                                "refundId": None, "refundedAt": None}

    messages = await query(runtime, "SELECT destination, topic, key, payload, status FROM pgbaton.outbox ORDER BY id")
    assert [m["destination"] for m in messages] == JOB_NAMES
    assert {m["topic"] for m in messages} == {"order.placed"}
    assert {m["key"] for m in messages} == {order["id"]}
    assert {m["status"] for m in messages} == {"pending"}
    assert messages[0]["payload"] == {"order_id": order["id"]}
    assert [j["status"] for j in order["jobs"]] == ["pending"] * 5


async def test_a_failing_message_insert_rolls_back_the_whole_order(runtime):
    async with runtime.pool.connection() as conn:
        await conn.execute("""
            CREATE OR REPLACE FUNCTION fail_billing_message() RETURNS trigger AS $$
            BEGIN
              IF NEW.destination = 'sync_billing' THEN RAISE EXCEPTION 'injected failure'; END IF;
              RETURN NEW;
            END $$ LANGUAGE plpgsql""")
        await conn.execute("CREATE TRIGGER fail_billing_message BEFORE INSERT ON pgbaton.outbox "
                           "FOR EACH ROW EXECUTE FUNCTION fail_billing_message()")
    try:
        with pytest.raises(psycopg.errors.RaiseException, match="injected failure"):
            await place_order(runtime.pool, order_body(("MUG-001", 1)), idempotency_key="atomic-test-1")
    finally:
        async with runtime.pool.connection() as conn:
            await conn.execute("DROP TRIGGER fail_billing_message ON pgbaton.outbox")
            await conn.execute("DROP FUNCTION fail_billing_message()")

    for table in ("orders", "order_items", "pgbaton.outbox", "pgbaton.idempotency_keys"):
        assert await scalar(runtime, f"SELECT count(*) FROM {table}") == 0, table

    # The key's claim rolled back too, so the same key works now.
    order, replayed = await place_order(runtime.pool, order_body(("MUG-001", 1)), idempotency_key="atomic-test-1")
    assert not replayed and order["id"].startswith("ord_")


async def test_a_repeated_key_replays_the_first_response(runtime):
    body = order_body(("MUG-001", 1))
    first, replayed1 = await place_order(runtime.pool, body, idempotency_key="same-key-1")
    second, replayed2 = await place_order(runtime.pool, body, idempotency_key="same-key-1")
    assert (replayed1, replayed2) == (False, True)
    assert json.dumps(first) == json.dumps(second)  # identical, key order included
    assert await scalar(runtime, "SELECT count(*) FROM orders") == 1
    assert await scalar(runtime, "SELECT count(*) FROM pgbaton.outbox") == 5

    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.pool, order_body(("MUG-001", 2)), idempotency_key="same-key-1")
    assert (exc.value.status, exc.value.code) == (422, "idempotency_key_reused")


async def test_a_failed_request_is_not_remembered(runtime):
    # Out of stock: refused, and the key isn't used up. After a restock the same
    # request with the same key goes through.
    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.pool, order_body(("LAMP-001", 2)), idempotency_key="lamp-key-1")
    assert exc.value.code == "insufficient_stock"
    async with runtime.pool.connection() as conn:
        await conn.execute("UPDATE products SET stock_on_hand = 2 WHERE sku = 'LAMP-001'")
    order, replayed = await place_order(runtime.pool, order_body(("LAMP-001", 2)), idempotency_key="lamp-key-1")
    assert not replayed and order["items"][0]["quantity"] == 2


async def test_concurrent_requests_with_one_key_create_one_order(runtime):
    body = order_body(("TEE-001", 1))
    results = await asyncio.gather(*[place_order(runtime.pool, body, idempotency_key="race-key-1") for _ in range(6)])
    assert len({order["id"] for order, _ in results}) == 1
    assert sum(not replayed for _, replayed in results) == 1
    assert await scalar(runtime, "SELECT count(*) FROM pgbaton.outbox") == 5


@pytest.mark.parametrize("body, field", [
    ({"customerEmail": "nope", "items": [{"sku": "MUG-001", "quantity": 1}]}, "customerEmail"),
    ({"customerEmail": "a@example.com", "items": []}, "items"),
    ({"customerEmail": "a@example.com", "items": [{"sku": "MUG-001", "quantity": 0}]}, "items[0].quantity"),
    ({"customerEmail": "a@example.com", "items": [{"sku": "MUG-001", "quantity": True}]}, "items[0].quantity"),
    ({"customerEmail": "a@example.com", "items": [{"quantity": 1}]}, "items[0].sku"),
    ({"customerEmail": "a@example.com", "items": [{"sku": "MUG-001", "quantity": 1}]}, "paymentMethod"),
    ({"customerEmail": "a@example.com", "paymentMethod": " ", "items": [{"sku": "MUG-001", "quantity": 1}]},
     "paymentMethod"),
])
async def test_validation(runtime, body, field):
    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.pool, body)
    assert exc.value.code == "validation_failed"
    assert field in [d["field"] for d in exc.value.details]


async def test_idempotency_key_length(runtime):
    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.pool, order_body(("MUG-001", 1)), idempotency_key="k" * 256)
    assert exc.value.code == "invalid_idempotency_key"


async def test_unknown_sku(runtime):
    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.pool, order_body(("NOPE-1", 1)))
    assert (exc.value.status, exc.value.code) == (422, "unknown_sku")


async def test_duplicate_lines_are_merged(runtime):
    order, _ = await place_order(runtime.pool, order_body(("MUG-001", 1), ("MUG-001", 2)))
    assert order["items"] == [{"sku": "MUG-001", "name": "Ceramic mug", "quantity": 3, "unitPriceCents": 1200}]


async def test_stock_promised_to_unreserved_orders_counts(runtime):
    # LAMP-001 has one unit. The first order hasn't been reserved by a worker yet, but
    # it has promised the unit: the second checkout must be refused.
    await place_order(runtime.pool, order_body(("LAMP-001", 1)))
    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.pool, order_body(("LAMP-001", 1)))
    assert (exc.value.status, exc.value.code) == (409, "insufficient_stock")
    assert exc.value.details == {"sku": "LAMP-001", "available": 0, "requested": 1}


async def test_concurrent_checkouts_of_the_last_unit(runtime):
    async def attempt(i):
        try:
            await place_order(runtime.pool, order_body(("LAMP-001", 1)), idempotency_key=f"lamp-buyer-{i}")
            return "ok"
        except CheckoutError as exc:
            return exc.code

    outcomes = await asyncio.gather(*[attempt(i) for i in range(8)])
    assert outcomes.count("ok") == 1
    assert outcomes.count("insufficient_stock") == 7
