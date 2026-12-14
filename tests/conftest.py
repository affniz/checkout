"""Test fixtures: a real PostgreSQL database, pgbaton's real dispatcher, and the fake
services in-process.

Set TEST_DATABASE_URL to a database the tests may wipe (default: checkout_test on localhost).
"""

import asyncio
import os
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import httpx
import psycopg
import pytest

from checkout.api import create_app
from checkout.config import Settings
from checkout.db import Runtime, install_schema
from checkout.fake_services import FakeState, create_fake_services
from checkout.seed import seed_products
from checkout.worker import Worker

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/checkout_test")
SERVICES_URL = "http://fake-services.test"
TABLES = ("order_items, stock_reservations, orders, products, delivery_attempts, workers, "
          "pgbaton.outbox, pgbaton.idempotency_keys, pgbaton.job_runs, pgbaton.job_schedules")


def make_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = dict(
        database_url=TEST_DATABASE_URL,
        db_pool_size=10,
        admin_token=None,
        services_url=SERVICES_URL,
        http_timeout_seconds=1,
        dispatcher_interval_seconds=0.05,
        dispatcher_lease_seconds=5,
        dispatcher_timeout_seconds=4,
        retry_delays="0.2,0.2",  # 3 attempts, 0.2 s apart
        retry_jitter=0,
        scheduler_interval_seconds=60,  # tests run scheduled jobs directly
        reservation_wait_seconds=0.5,
        heartbeat_seconds=0.2,
    )
    values.update(overrides)
    return Settings(_env_file=None, **values)


@pytest.fixture(scope="session", autouse=True)
def _schema() -> None:
    async def install() -> None:
        async with await psycopg.AsyncConnection.connect(TEST_DATABASE_URL) as conn:
            await install_schema(conn)

    asyncio.run(install())


@pytest.fixture
def settings() -> Settings:
    return make_settings()


@pytest.fixture
async def runtime(settings: Settings) -> AsyncIterator[Runtime]:
    rt = Runtime.create(settings)
    await rt.open()
    async with rt.pool.connection() as conn:
        await conn.execute(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE")
    await seed_products(rt.pool)
    yield rt
    await rt.close()


@pytest.fixture
def fake_app():
    return create_fake_services(hang_seconds=2)


@pytest.fixture
def fake(fake_app) -> FakeState:
    return fake_app.state.fake


@pytest.fixture
async def services_http(fake_app) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=fake_app), base_url=SERVICES_URL) as client:
        yield client


@pytest.fixture
async def api(runtime: Runtime) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(runtime)),
                                 base_url="http://api.test") as client:
        yield client


async def query(runtime: Runtime, sql: str, params: Any = None) -> list[dict[str, Any]]:
    async with runtime.pool.connection() as conn:
        cur = await conn.execute(sql, params)
        return await cur.fetchall() if cur.description else []


async def scalar(runtime: Runtime, sql: str, params: Any = None) -> Any:
    rows = await query(runtime, sql, params)
    return next(iter(rows[0].values()))


@asynccontextmanager
async def running_workers(runtime: Runtime, http: httpx.AsyncClient, count: int = 1) -> AsyncIterator[list[Worker]]:
    workers = [Worker(runtime, http, scheduler=False) for _ in range(count)]
    tasks = [asyncio.create_task(w.run()) for w in workers]
    try:
        yield workers
    finally:
        for w in workers:
            w.stop()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=15)


async def wait_until(predicate: Callable[[], Awaitable[bool]], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while not await predicate():
        if time.monotonic() > deadline:
            raise AssertionError("timed out waiting for condition")
        await asyncio.sleep(0.05)


async def outbox_idle(runtime: Runtime) -> bool:
    return await scalar(runtime, "SELECT count(*) FROM pgbaton.outbox WHERE status = 'pending'") == 0


@pytest.fixture
def run_until_idle(runtime: Runtime, services_http: httpx.AsyncClient):
    """Run workers until no outbox message is pending."""

    async def run(timeout: float = 30.0, workers: int = 1) -> None:
        async with running_workers(runtime, services_http, workers):
            await wait_until(lambda: outbox_idle(runtime), timeout)

    return run


def order_body(*items: tuple[str, int], email: str = "buyer@example.com",
               payment_method: str = "pm_card_visa") -> dict[str, Any]:
    return {"customerEmail": email, "paymentMethod": payment_method,
            "items": [{"sku": sku, "quantity": qty} for sku, qty in items]}
