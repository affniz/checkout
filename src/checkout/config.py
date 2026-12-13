"""Runtime configuration, read from environment variables (or a .env file)."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from pgrelay.config.settings import Settings as PgRelaySettings


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/checkout"
    port: int = 3000
    admin_token: str | None = None

    # External services (the fake email / warehouse / billing API in development).
    services_url: str = "http://127.0.0.1:4010"
    http_timeout_seconds: float = Field(default=5.0, gt=0)
    fake_services_port: int = 4010
    fake_failure_rate: float = Field(default=0.0, ge=0, le=1)
    fake_latency_ms: int = Field(default=0, ge=0)

    # PgRelay queue and worker.
    queue_name: str = "orders"
    job_max_attempts: int = Field(default=8, ge=1, le=100)
    job_timeout_seconds: int = Field(default=30, ge=1, le=120)
    worker_concurrency: int = Field(default=8, ge=1, le=256)
    worker_poll_interval_seconds: float = Field(default=0.25, ge=0.05, le=60)
    worker_lease_seconds: int = Field(default=30, ge=5, le=3600)
    retry_base_seconds: int = Field(default=1, ge=1)
    retry_max_seconds: int = Field(default=300, ge=1)
    # How long a confirmation / warehouse / billing job waits in-process for the
    # order's stock reservation before giving up the attempt and retrying later.
    reservation_wait_seconds: float = Field(default=3.0, ge=0)

    def pgrelay(self) -> PgRelaySettings:
        """PgRelay settings derived from ours, so one DATABASE_URL configures everything."""
        return PgRelaySettings(
            database_url=self.database_url,
            worker_queues=self.queue_name,
            worker_concurrency=self.worker_concurrency,
            worker_batch_size=self.worker_concurrency,
            worker_poll_interval_seconds=self.worker_poll_interval_seconds,
            worker_lease_seconds=self.worker_lease_seconds,
            retry_base_seconds=self.retry_base_seconds,
            retry_max_seconds=self.retry_max_seconds,
            db_pool_size=self.worker_concurrency + 4,
            db_max_overflow=4,
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
