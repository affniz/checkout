"""Database engine, sessions and schema setup."""

import asyncio
import logging
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from pgrelay.db import migrations as pgrelay_migrations
from pgrelay.sdk.client import PgRelayClient

from checkout.config import Settings


class Base(DeclarativeBase):
    pass


def create_engine(settings: Settings) -> AsyncEngine:
    return create_async_engine(settings.database_url, pool_pre_ping=True, pool_size=10, max_overflow=10)


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False, autoflush=False)


@dataclass
class Runtime:
    """Everything the API and the worker share: config, DB access and the PgRelay client."""

    settings: Settings
    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    relay: PgRelayClient

    @classmethod
    def create(cls, settings: Settings) -> "Runtime":
        engine = create_engine(settings)
        return cls(settings, engine, create_session_factory(engine), PgRelayClient(settings.pgrelay()))

    async def close(self) -> None:
        await self.engine.dispose()


async def create_schema(settings: Settings, engine: AsyncEngine) -> None:
    """Create PgRelay's tables (its own Alembic migrations) and this app's tables."""
    from checkout import models  # noqa: F401  (registers the tables on Base.metadata)

    # PgRelay's migrations run synchronously (Alembic + psycopg); keep them off the event loop.
    # PgRelay 0.1.2's Alembic env re-renders the URL into a ConfigParser, which
    # treats "%" as interpolation. Fail with a readable message instead.
    if "%" in settings.database_url:
        raise RuntimeError(
            "DATABASE_URL contains a percent-encoded character, which PgRelay's "
            "migrations cannot handle. Use a host:port URL and a password without "
            "characters that need encoding."
        )
    await asyncio.to_thread(_upgrade_keeping_logging, settings)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


def _upgrade_keeping_logging(settings: Settings) -> None:
    """Run PgRelay's migrations without losing our logging setup.

    PgRelay's Alembic env calls logging.config.fileConfig, which replaces the
    root handlers and disables every logger that already exists.
    """
    root = logging.getLogger()
    level, handlers = root.level, root.handlers[:]
    loggers = [lg for lg in logging.Logger.manager.loggerDict.values() if isinstance(lg, logging.Logger)]
    disabled = {lg: lg.disabled for lg in loggers}
    try:
        pgrelay_migrations.upgrade(settings.pgrelay())
    finally:
        root.setLevel(level)
        root.handlers[:] = handlers
        for lg in logging.Logger.manager.loggerDict.values():
            if isinstance(lg, logging.Logger):
                lg.disabled = disabled.get(lg, False)


async def ping(engine: AsyncEngine) -> None:
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
