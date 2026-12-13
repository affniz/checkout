from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from checkout.models import Product

SAMPLE_PRODUCTS = [
    {"sku": "MUG-001", "name": "Ceramic mug", "price_cents": 1200, "stock_on_hand": 50},
    {"sku": "TEE-001", "name": "Logo t-shirt", "price_cents": 2500, "stock_on_hand": 20},
    {"sku": "POSTER-001", "name": "Poster (A2)", "price_cents": 900, "stock_on_hand": 5},
    {"sku": "LAMP-001", "name": "Desk lamp", "price_cents": 4900, "stock_on_hand": 1},
]


async def seed_products(session_factory: async_sessionmaker[AsyncSession], products=SAMPLE_PRODUCTS) -> int:
    """Insert sample products; existing SKUs are left untouched. Returns rows inserted."""
    async with session_factory() as session, session.begin():
        result = await session.execute(
            insert(Product).values(products).on_conflict_do_nothing(index_elements=["sku"]).returning(Product.id)
        )
        return len(result.all())
