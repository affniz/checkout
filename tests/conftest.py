"""Test fixtures: a real PostgreSQL database, PgRelay's real worker, and the fake services in-process.

Set TEST_DATABASE_URL to a database the tests may wipe (default: checkout_test on localhost).
"""

import asyncio
import os
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
from sqlalchemy import text

from checkout.api import create_app
from checkout.config import Settings
from checkout.db import Runtime, create_schema
from checkout.fake_services import FakeState, create_fake_services
from checkout.seed import seed_products
from checkout.worker import create_worker

TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/checkout_test"
)
SERVICES_URL = "http://fake-services.test"
TABLES = ("order_items, stock_reservations, orders, products, "
          "pgrelay_attempt, pgrelay_job, pgrelay_worker, pgrelay_queue")


def make_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = dict(
        database_url=TEST_DATABASE_URL,
        admin_token=None,
        services_url=SERVICES_URL,
        http_timeout_seconds=2,
        job_max_attempts=5,
        worker_concurrency=4,
        worker_poll_interval_seconds=0.05,
        worker_lease_seconds=5,
        retry_base_seconds=1,
        retry_max_seconds=1,  # PgRelay's smallest backoff: every retry waits 1 s
        reservation_wait_seconds=0.5,
    )
    values.update(overrides)
    return Settings(_env_file=None, **values)


@pytest.fixture(scope="session", autouse=True)
def _schema() -> None:
    settings = make_settings()
    runtime = Runtime.create(settings)

    async def migrate() -> None:
        try:
            await create_schema(settings, runtime.engine)
        finally:
            await runtime.close()

    asyncio.run(migrate())


@pytest.fixture
def settings() -> Settings:
    return make_settings()


@pytest.fixture
async def runtime(settings: Settings) -> AsyncIterator[Runtime]:
    rt = Runtime.create(settings)
    async with rt.engine.begin() as conn:
        await conn.execute(text(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE"))
    await seed_products(rt.session_factory)
    yield rt
    await rt.close()


@pytest.fixture
def fake_app():
    return create_fake_services(hang_seconds=3)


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


async def active_jobs(runtime: Runtime) -> int:
    async with runtime.session_factory() as session:
        return await session.scalar(text("SELECT count(*) FROM pgrelay_job WHERE status IN ('pending', 'leased')"))


@asynccontextmanager
async def running_worker(runtime: Runtime, http: httpx.AsyncClient, count: int = 1) -> AsyncIterator[list]:
    workers = [create_worker(runtime, http) for _ in range(count)]
    tasks = [asyncio.create_task(w.run()) for w in workers]
    try:
        yield workers
    finally:
        for w in workers:
            w.request_stop()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=15)


async def wait_until(predicate: Callable[[], Awaitable[bool]], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while not await predicate():
        if time.monotonic() > deadline:
            raise AssertionError("timed out waiting for condition")
        await asyncio.sleep(0.05)


@pytest.fixture
def run_until_idle(runtime: Runtime, services_http: httpx.AsyncClient):
    """Run PgRelay workers until no job is pending or leased."""

    async def run(timeout: float = 30.0, workers: int = 1) -> None:
        async with running_worker(runtime, services_http, workers):
            await wait_until(lambda: _idle(runtime), timeout)

    return run


async def _idle(runtime: Runtime) -> bool:
    return await active_jobs(runtime) == 0


def order_body(*items: tuple[str, int], email: str = "buyer@example.com") -> dict[str, Any]:
    return {"customerEmail": email, "items": [{"sku": sku, "quantity": qty} for sku, qty in items]}
