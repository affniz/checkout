"""The worker process: pgbaton's Dispatcher (outbox deliveries) and Scheduler
(scheduled jobs), plus a heartbeat so the dashboard can show idle workers too.

Run as many workers as you like: the dispatcher's claims use FOR UPDATE SKIP LOCKED, and
each scheduled run happens once across all of them.
"""

import asyncio
import contextlib
import logging
import os
import socket
import uuid

import httpx

from checkout.db import Runtime
from checkout.handlers import build_dispatcher
from checkout.scheduled import build_scheduler
from checkout.services import ServiceClient

log = logging.getLogger("checkout.worker")


class Worker:
    def __init__(self, runtime: Runtime, http: httpx.AsyncClient, *, scheduler: bool = True) -> None:
        s = runtime.settings
        self.runtime = runtime
        self.id = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        services = ServiceClient(http, s.services_url, s.http_timeout_seconds)
        # Several dispatchers share the pool; SKIP LOCKED gives each its own batch.
        self.dispatchers = [
            build_dispatcher(
                runtime.pool, services, worker_id=self.id, retry=s.retry_policy(),
                interval=s.dispatcher_interval_seconds, batch_size=s.dispatcher_batch_size,
                lease=s.dispatcher_lease_seconds, timeout=s.dispatcher_timeout_seconds,
                reservation_wait_seconds=s.reservation_wait_seconds,
            )
            for _ in range(s.dispatchers)
        ]
        self.scheduler = build_scheduler(runtime.pool, interval=s.scheduler_interval_seconds) if scheduler else None
        self._stop = asyncio.Event()

    async def run(self) -> None:
        """Run until stop(). In-flight deliveries and jobs finish first."""
        self._stop.clear()
        log.info("worker %s: %d dispatchers delivering %s", self.id, len(self.dispatchers),
                 ", ".join(self.dispatchers[0].handlers))
        tasks = [*(d.run() for d in self.dispatchers), self._heartbeat()]
        if self.scheduler:
            tasks.append(self.scheduler.run())
        await asyncio.gather(*tasks)

    def stop(self) -> None:
        for d in self.dispatchers:
            d.stop()
        if self.scheduler:
            self.scheduler.stop()
        self._stop.set()

    async def _heartbeat(self) -> None:
        while not self._stop.is_set():
            try:
                async with self.runtime.pool.connection() as conn:
                    await conn.execute(
                        "INSERT INTO workers (id, hostname, pid) VALUES (%s, %s, %s)"
                        " ON CONFLICT (id) DO UPDATE SET last_seen = now()",
                        (self.id, socket.gethostname(), os.getpid()),
                    )
            except Exception:
                log.exception("worker heartbeat failed")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), self.runtime.settings.heartbeat_seconds)
