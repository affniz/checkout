"""Placing an order: one PostgreSQL transaction writes the order and its four PgRelay jobs."""

import asyncio

import pytest
from sqlalchemy import text

from pgrelay.errors import RepositoryError

from checkout.orders import CheckoutError, JOB_NAMES, place_order
from conftest import order_body


async def scalar(runtime, sql, **params):
    async with runtime.session_factory() as session:
        return await session.scalar(text(sql), params)


async def test_order_and_its_four_jobs_are_written_together(runtime):
    order, replayed = await place_order(runtime.session_factory, runtime.relay,
                                        order_body(("MUG-001", 2), ("TEE-001", 1)))
    assert not replayed
    assert order["status"] == "processing"
    assert order["totalCents"] == 2 * 1200 + 2500
    assert order["stock"] == {"status": "pending", "error": None}

    async with runtime.session_factory() as session:
        jobs = (await session.execute(text(
            "SELECT name, status, priority, idempotency_key, dedupe_key, queue_name "
            "FROM pgrelay_job ORDER BY priority DESC, name"
        ))).mappings().all()
    assert sorted(j["name"] for j in jobs) == sorted(JOB_NAMES)
    assert {j["status"] for j in jobs} == {"pending"}
    assert {j["dedupe_key"] for j in jobs} == {order["id"]}
    assert {j["queue_name"] for j in jobs} == {"orders"}
    assert jobs[0]["name"] == "reserve_stock" and jobs[0]["priority"] > jobs[1]["priority"]
    assert {j["idempotency_key"] for j in jobs} == {f"{order['id']}:{n}" for n in JOB_NAMES}


async def test_a_failing_job_insert_rolls_back_the_whole_order(runtime):
    # Make PgRelay's INSERT of the last job fail inside the checkout transaction.
    async with runtime.engine.begin() as conn:
        await conn.execute(text("""
            CREATE OR REPLACE FUNCTION fail_billing_job() RETURNS trigger AS $$
            BEGIN
              IF NEW.name = 'sync_billing' THEN RAISE EXCEPTION 'injected failure'; END IF;
              RETURN NEW;
            END $$ LANGUAGE plpgsql"""))
        await conn.execute(text("CREATE TRIGGER fail_billing_job BEFORE INSERT ON pgrelay_job "
                                "FOR EACH ROW EXECUTE FUNCTION fail_billing_job()"))
    try:
        # PgRelay wraps the database error and rolls back our session.
        with pytest.raises(RepositoryError) as exc:
            await place_order(runtime.session_factory, runtime.relay, order_body(("MUG-001", 1)),
                              idempotency_key="atomic-test-1")
        assert "injected failure" in str(exc.value.__cause__)
    finally:
        async with runtime.engine.begin() as conn:
            await conn.execute(text("DROP TRIGGER fail_billing_job ON pgrelay_job"))
            await conn.execute(text("DROP FUNCTION fail_billing_job()"))

    assert await scalar(runtime, "SELECT count(*) FROM orders") == 0
    assert await scalar(runtime, "SELECT count(*) FROM order_items") == 0
    assert await scalar(runtime, "SELECT count(*) FROM pgrelay_job") == 0

    # And the same key works afterwards: nothing half-written is left behind.
    order, replayed = await place_order(runtime.session_factory, runtime.relay, order_body(("MUG-001", 1)),
                                        idempotency_key="atomic-test-1")
    assert not replayed and order["id"].startswith("ord_")


async def test_idempotency_key_returns_the_same_order(runtime):
    body = order_body(("MUG-001", 1))
    first, replayed1 = await place_order(runtime.session_factory, runtime.relay, body, idempotency_key="same-key-1")
    second, replayed2 = await place_order(runtime.session_factory, runtime.relay, body, idempotency_key="same-key-1")
    assert (replayed1, replayed2) == (False, True)
    assert first["id"] == second["id"]
    assert await scalar(runtime, "SELECT count(*) FROM orders") == 1
    assert await scalar(runtime, "SELECT count(*) FROM pgrelay_job") == 4

    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.session_factory, runtime.relay, order_body(("MUG-001", 2)),
                          idempotency_key="same-key-1")
    assert (exc.value.status, exc.value.code) == (422, "idempotency_key_reused")


async def test_concurrent_requests_with_one_key_create_one_order(runtime):
    body = order_body(("TEE-001", 1))
    results = await asyncio.gather(*[
        place_order(runtime.session_factory, runtime.relay, body, idempotency_key="race-key-1") for _ in range(6)
    ])
    assert len({order["id"] for order, _ in results}) == 1
    assert sum(not replayed for _, replayed in results) == 1
    assert await scalar(runtime, "SELECT count(*) FROM pgrelay_job") == 4


@pytest.mark.parametrize("body, field", [
    ({"customerEmail": "nope", "items": [{"sku": "MUG-001", "quantity": 1}]}, "customerEmail"),
    ({"customerEmail": "a@example.com", "items": []}, "items"),
    ({"customerEmail": "a@example.com", "items": [{"sku": "MUG-001", "quantity": 0}]}, "items[0].quantity"),
    ({"customerEmail": "a@example.com", "items": [{"sku": "MUG-001", "quantity": True}]}, "items[0].quantity"),
    ({"customerEmail": "a@example.com", "items": [{"quantity": 1}]}, "items[0].sku"),
])
async def test_validation(runtime, body, field):
    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.session_factory, runtime.relay, body)
    assert exc.value.code == "validation_failed"
    assert field in [d["field"] for d in exc.value.details]


async def test_unknown_sku(runtime):
    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.session_factory, runtime.relay, order_body(("NOPE-1", 1)))
    assert (exc.value.status, exc.value.code) == (422, "unknown_sku")


async def test_duplicate_lines_are_merged(runtime):
    order, _ = await place_order(runtime.session_factory, runtime.relay,
                                 order_body(("MUG-001", 1), ("MUG-001", 2)))
    assert order["items"] == [{"sku": "MUG-001", "name": "Ceramic mug", "quantity": 3, "unitPriceCents": 1200}]


async def test_stock_promised_to_unreserved_orders_counts(runtime):
    # LAMP-001 has one unit. The first order hasn't been reserved by a worker
    # yet, but it has promised the unit: the second checkout must be refused.
    await place_order(runtime.session_factory, runtime.relay, order_body(("LAMP-001", 1)))
    with pytest.raises(CheckoutError) as exc:
        await place_order(runtime.session_factory, runtime.relay, order_body(("LAMP-001", 1)))
    assert (exc.value.status, exc.value.code) == (409, "insufficient_stock")
    assert exc.value.details == {"sku": "LAMP-001", "available": 0, "requested": 1}


async def test_concurrent_checkouts_of_the_last_unit(runtime):
    async def attempt(i):
        try:
            await place_order(runtime.session_factory, runtime.relay, order_body(("LAMP-001", 1)),
                              idempotency_key=f"lamp-buyer-{i}")
            return "ok"
        except CheckoutError as exc:
            return exc.code

    outcomes = await asyncio.gather(*[attempt(i) for i in range(8)])
    assert outcomes.count("ok") == 1
    assert outcomes.count("insufficient_stock") == 7
