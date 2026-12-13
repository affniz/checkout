"""Runtime configuration, read from environment variables (or a .env file)."""

from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from pgbaton import RetryPolicy


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # A libpq connection string or URL, used by psycopg and pgbaton alike.
    database_url: str = "postgresql://postgres:postgres@localhost:5432/checkout"
    db_pool_size: int = Field(default=30, ge=4)
    port: int = 3000
    admin_token: str | None = None

    # External services (the fake email / warehouse / billing API in development).
    services_url: str = "http://127.0.0.1:4010"
    http_timeout_seconds: float = Field(default=5.0, gt=0)
    fake_services_port: int = 4010
    fake_failure_rate: float = Field(default=0.0, ge=0, le=1)
    fake_latency_ms: int = Field(default=0, ge=0)

    # pgbaton's outbox dispatchers. A dispatcher records a batch, and claims the next,
    # only once every send in it has finished, so one slow send holds up its whole
    # batch. Several small-batch dispatchers per worker keep deliveries flowing.
    dispatchers: int = Field(default=8, ge=1, le=64)
    dispatcher_batch_size: int = Field(default=10, ge=1)
    dispatcher_interval_seconds: float = Field(default=0.25, gt=0)
    dispatcher_lease_seconds: float = Field(default=60, gt=0)
    dispatcher_timeout_seconds: float = Field(default=30, gt=0)
    # Seconds to wait after failed attempt 1, 2, ...; the attempt after the last delay
    # is the final one. Empty means pgbaton's default (8 attempts over about 9 hours).
    retry_delays: str = ""
    retry_jitter: float = Field(default=0.2, ge=0, lt=1)

    # pgbaton's scheduler: seconds between checks for due jobs.
    scheduler_interval_seconds: float = Field(default=15, gt=0)

    # How long a confirmation / warehouse / billing delivery waits in-process for the
    # order's stock reservation before giving up the attempt and retrying later.
    reservation_wait_seconds: float = Field(default=3.0, ge=0)
    heartbeat_seconds: float = Field(default=5.0, gt=0)

    @field_validator("retry_delays")
    @classmethod
    def _delays_are_numbers(cls, value: str) -> str:
        _parse_delays(value)
        return value

    def retry_policy(self) -> RetryPolicy:
        delays = _parse_delays(self.retry_delays)
        return RetryPolicy(jitter=self.retry_jitter) if delays is None else RetryPolicy(delays, self.retry_jitter)


def _parse_delays(value: str) -> tuple[float, ...] | None:
    if not value.strip():
        return None
    delays = tuple(float(part) for part in value.split(","))
    if any(d < 0 for d in delays):
        raise ValueError("retry delays must be zero or more seconds")
    return delays


@lru_cache
def get_settings() -> Settings:
    return Settings()
