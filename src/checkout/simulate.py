"""Realistic checkout traffic for the dashboard.

About 10% of checkouts are sent twice with the same Idempotency-Key (a client
retry), about 5% pay with a card the fake payment provider declines, about 2% of orders
are refunded a few seconds later (support giving money back), and products running
low are restocked now and then (a delivery).
"""

import asyncio
import random
import uuid
from collections import Counter

import httpx

DECLINED_CARDS = ["pm_card_declined", "pm_card_insufficient_funds"]
NAMES = ["ada", "grace", "alan", "edsger", "barbara", "ken", "margaret", "linus", "radia", "donald"]


async def simulate(api: str, rate: float, duration: float, admin_token: str | None = None) -> None:
    counts: Counter[str] = Counter()
    to_refund: list[tuple[float, str]] = []  # (when, order id)
    admin_headers = {"authorization": f"Bearer {admin_token}"} if admin_token else {}
    loop = asyncio.get_running_loop()
    deadline = loop.time() + duration

    async with httpx.AsyncClient(base_url=api, timeout=10) as http:

        async def restock_low() -> list[dict]:
            products = (await http.get("/products")).json()["products"]
            for p in products:
                # Low stock usually gets a delivery sized to the traffic; sometimes it
                # runs out for a while, so the dashboard also shows 409s.
                if p["available"] < 2 * rate and random.random() < 0.6:
                    await http.post(f"/admin/products/{p['sku']}/restock", headers=admin_headers,
                                    json={"quantity": random.randint(10, 20) * max(1, round(rate))})
                    counts["restock"] += 1
            return products

        async def checkout(products: list[dict]) -> None:
            lines: Counter[str] = Counter()
            for _ in range(random.randint(1, 3)):
                lines[random.choice(products)["sku"]] += random.randint(1, 2)
            body = {"customerEmail": f"{random.choice(NAMES)}.{random.randint(100, 999)}@example.com",
                    "paymentMethod": random.choice(DECLINED_CARDS) if random.random() < 0.05 else "pm_card_visa",
                    "items": [{"sku": sku, "quantity": q} for sku, q in lines.items()]}
            headers = {"idempotency-key": f"sim-{uuid.uuid4()}"}
            for _ in range(2 if random.random() < 0.1 else 1):
                try:
                    res = await http.post("/orders", json=body, headers=headers)
                except httpx.HTTPError:
                    counts["network_error"] += 1
                    continue
                counts[str(res.status_code)] += 1
                if res.status_code == 201 and body["paymentMethod"] == "pm_card_visa" and random.random() < 0.02:
                    to_refund.append((loop.time() + 3, res.json()["id"]))

        async def refund_due() -> None:
            for when, order_id in [r for r in to_refund if r[0] <= loop.time()]:
                to_refund.remove((when, order_id))
                res = await http.post(f"/admin/orders/{order_id}/refund", headers=admin_headers)
                counts["refund" if res.status_code == 202 else f"refund_{res.status_code}"] += 1

        products = await restock_low()
        tick = 0
        while loop.time() < deadline:
            started = loop.time()
            tick += 1
            if tick % 2 == 0:
                products = await restock_low()
            burst = int(rate) + (1 if random.random() < rate % 1 else 0)
            await asyncio.gather(*(checkout(products) for _ in range(burst)), refund_due())
            await asyncio.sleep(max(0.0, 1 - (loop.time() - started)))
    print("responses by status:", dict(counts))
