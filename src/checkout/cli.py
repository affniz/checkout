"""`checkout` command line.

  checkout migrate         install pgbaton's tables and create this app's
  checkout seed            insert sample products
  checkout api             run the HTTP API (and dashboard)
  checkout worker          deliver outbox messages and run scheduled jobs (run as many as you like)
  checkout fake-services   run the fake email / warehouse / billing API
  checkout dev             all of the above in one process
  checkout simulate        generate checkout traffic against a running API
"""

import argparse
import asyncio
import logging
import signal

import httpx
import uvicorn

from checkout.api import create_app
from checkout.config import Settings, get_settings
from checkout.db import Runtime, install_schema
from checkout.fake_services import create_fake_services
from checkout.seed import seed_products
from checkout.worker import Worker

log = logging.getLogger("checkout")


def _configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # one INFO line per request is noise


async def _with_runtime(settings: Settings, fn) -> None:
    runtime = Runtime.create(settings)
    await runtime.open()
    try:
        await fn(runtime)
    finally:
        await runtime.close()


async def migrate(runtime: Runtime) -> None:
    async with runtime.pool.connection() as conn:
        await install_schema(conn)
    log.info("schema ready")


async def seed(runtime: Runtime) -> None:
    log.info("seeded %d product(s)", await seed_products(runtime.pool))


def _server(app, port: int) -> uvicorn.Server:
    return uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", lifespan="on"))


async def run_worker(runtime: Runtime) -> None:
    async with httpx.AsyncClient() as http:
        worker = Worker(runtime, http)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, worker.stop)  # finish in-flight work, then exit
        await worker.run()


async def dev(runtime: Runtime) -> None:
    """Fake services + API + worker in one process, for local development."""
    settings = runtime.settings
    await migrate(runtime)
    await seed(runtime)
    fake = _server(create_fake_services(failure_rate=settings.fake_failure_rate,
                                        latency_ms=settings.fake_latency_ms), settings.fake_services_port)
    api = _server(create_app(runtime), settings.port)
    async with httpx.AsyncClient() as http:
        worker = Worker(runtime, http)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        tasks = [asyncio.create_task(t) for t in (fake.serve(), api.serve(), worker.run())]
        log.info("dev stack up: api http://127.0.0.1:%d (dashboard at /dashboard), fake services :%d",
                 settings.port, settings.fake_services_port)
        await stop.wait()
        worker.stop()
        api.should_exit = fake.should_exit = True
        await asyncio.gather(*tasks, return_exceptions=True)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="checkout", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("migrate", "seed", "api", "worker", "fake-services", "dev"):
        sub.add_parser(name)
    sim = sub.add_parser("simulate", help="generate checkout traffic against a running API")
    sim.add_argument("--rate", type=float, default=2.0, help="orders per second")
    sim.add_argument("--duration", type=float, default=120, help="seconds")
    sim.add_argument("--api", default=None, help="API base URL (default http://127.0.0.1:$PORT)")
    args = parser.parse_args(argv)

    _configure_logging()
    settings = get_settings()
    commands = {"migrate": migrate, "seed": seed, "worker": run_worker, "dev": dev}
    if args.command in commands:
        asyncio.run(_with_runtime(settings, commands[args.command]))
    elif args.command == "api":
        uvicorn.run(create_app(Runtime.create(settings), manage_runtime=True), host="127.0.0.1", port=settings.port)
    elif args.command == "fake-services":
        uvicorn.run(create_fake_services(failure_rate=settings.fake_failure_rate, latency_ms=settings.fake_latency_ms),
                    host="127.0.0.1", port=settings.fake_services_port)
    elif args.command == "simulate":
        from checkout.simulate import simulate

        asyncio.run(simulate(args.api or f"http://127.0.0.1:{settings.port}", args.rate, args.duration,
                             settings.admin_token))
