"""`checkout` command line.

  checkout migrate         create PgRelay's tables and this app's tables
  checkout seed            insert sample products
  checkout api             run the HTTP API (and dashboard)
  checkout worker          run a PgRelay worker (run as many as you like)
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
from checkout.db import Runtime, create_schema
from checkout.fake_services import create_fake_services
from checkout.seed import seed_products
from checkout.worker import create_worker

log = logging.getLogger("checkout")


def _configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # one INFO line per request is noise


async def migrate(settings: Settings) -> None:
    runtime = Runtime.create(settings)
    try:
        await create_schema(settings, runtime.engine)
    finally:
        await runtime.close()
    log.info("schema ready")


async def seed(settings: Settings) -> None:
    runtime = Runtime.create(settings)
    try:
        log.info("seeded %d product(s)", await seed_products(runtime.session_factory))
    finally:
        await runtime.close()


def _server(app, port: int) -> uvicorn.Server:
    return uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", lifespan="on"))


async def run_worker(settings: Settings) -> None:
    runtime = Runtime.create(settings)
    async with httpx.AsyncClient() as http:
        runner = create_worker(runtime, http)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, runner.request_stop)  # finish in-flight jobs, then exit
        log.info("worker %s polling queue %r", runner.worker_id, settings.queue_name)
        try:
            await runner.run()
        finally:
            await runtime.close()


async def dev(settings: Settings) -> None:
    """Fake services + API + worker in one process, for local development."""
    await migrate(settings)
    await seed(settings)
    fake = _server(create_fake_services(failure_rate=settings.fake_failure_rate,
                                        latency_ms=settings.fake_latency_ms), settings.fake_services_port)
    runtime = Runtime.create(settings)
    api = _server(create_app(runtime), settings.port)
    async with httpx.AsyncClient() as http:
        runner = create_worker(runtime, http)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        tasks = [asyncio.create_task(t) for t in (fake.serve(), api.serve(), runner.run())]
        log.info("dev stack up: api http://127.0.0.1:%d (dashboard at /dashboard), fake services :%d",
                 settings.port, settings.fake_services_port)
        await stop.wait()
        runner.request_stop()
        api.should_exit = fake.should_exit = True
        await asyncio.gather(*tasks, return_exceptions=True)
    await runtime.close()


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
    if args.command == "migrate":
        asyncio.run(migrate(settings))
    elif args.command == "seed":
        asyncio.run(seed(settings))
    elif args.command == "api":
        uvicorn.run(create_app(Runtime.create(settings), manage_runtime=True), host="127.0.0.1", port=settings.port)
    elif args.command == "worker":
        asyncio.run(run_worker(settings))
    elif args.command == "fake-services":
        uvicorn.run(create_fake_services(failure_rate=settings.fake_failure_rate, latency_ms=settings.fake_latency_ms),
                    host="127.0.0.1", port=settings.fake_services_port)
    elif args.command == "dev":
        asyncio.run(dev(settings))
    elif args.command == "simulate":
        from checkout.simulate import simulate

        asyncio.run(simulate(args.api or f"http://127.0.0.1:{settings.port}", args.rate, args.duration,
                             settings.admin_token))
