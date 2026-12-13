"""Worker wiring: PgRelay's WorkerRunner running this app's handlers."""

import httpx

from pgrelay.worker.runner import WorkerRunner

from checkout.db import Runtime
from checkout.jobs import build_registry
from checkout.services import ServiceClient


def create_worker(runtime: Runtime, http: httpx.AsyncClient) -> WorkerRunner:
    """A PgRelay worker for the orders queue.

    PgRelay claims jobs (FOR UPDATE SKIP LOCKED), holds and heartbeats their
    leases, records every attempt, retries with backoff and dead-letters; the
    handlers do the order-specific work. Both share the app's connection pool.
    """
    settings = runtime.settings
    services = ServiceClient(http, settings.services_url, settings.http_timeout_seconds)
    registry = build_registry(runtime.session_factory, services,
                              reservation_wait_seconds=settings.reservation_wait_seconds)
    return WorkerRunner(settings=settings.pgrelay(), session_factory=runtime.session_factory,
                        handler_registry=registry)
