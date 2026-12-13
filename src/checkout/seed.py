from psycopg_pool import AsyncConnectionPool

SAMPLE_PRODUCTS = [
    {"sku": "MUG-001", "name": "Ceramic mug", "price_cents": 1200, "stock_on_hand": 50},
    {"sku": "TEE-001", "name": "Logo t-shirt", "price_cents": 2500, "stock_on_hand": 20},
    {"sku": "POSTER-001", "name": "Poster (A2)", "price_cents": 900, "stock_on_hand": 5},
    {"sku": "LAMP-001", "name": "Desk lamp", "price_cents": 4900, "stock_on_hand": 1},
]


async def seed_products(pool: AsyncConnectionPool, products: list[dict] = SAMPLE_PRODUCTS) -> int:
    """Insert sample products; existing SKUs are left untouched. Returns rows inserted."""
    inserted = 0
    async with pool.connection() as conn, conn.transaction():
        for p in products:
            cur = await conn.execute(
                "INSERT INTO products (sku, name, price_cents, stock_on_hand)"
                " VALUES (%(sku)s, %(name)s, %(price_cents)s, %(stock_on_hand)s) ON CONFLICT (sku) DO NOTHING",
                p,
            )
            inserted += cur.rowcount
    return inserted
