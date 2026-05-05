from __future__ import annotations

import asyncio
import pathlib
from typing import AsyncIterator, Iterator

import asyncpg
import pytest
import pytest_asyncio

MIGRATIONS_DIR = pathlib.Path(__file__).resolve().parents[2] / "migrations"


async def _apply_migrations(dsn: str) -> None:
    conn = await asyncpg.connect(dsn=dsn)
    try:
        for sql_file in sorted(MIGRATIONS_DIR.glob("*.sql")):
            await conn.execute(sql_file.read_text())
    finally:
        await conn.close()


@pytest.fixture(scope="session")
def postgres_dsn() -> Iterator[str]:
    """Spins up an ephemeral Postgres container for the session and applies
    migrations exactly once. Tests get their own short-lived pool against it."""
    try:
        from testcontainers.postgres import PostgresContainer  # type: ignore[import-not-found]
    except ImportError:
        pytest.skip("testcontainers not installed")

    try:
        container = PostgresContainer("postgres:16-alpine")
        container.start()
    except Exception as exc:  # docker daemon unreachable / image pull failed
        pytest.skip(f"Docker not available for integration tests: {exc}")

    try:
        raw = container.get_connection_url()
        dsn = raw.replace("postgresql+psycopg2", "postgresql")
        # Migrations run in a throwaway loop so they don't bind asyncpg state to it.
        asyncio.run(_apply_migrations(dsn))
        yield dsn
    finally:
        container.stop()


@pytest_asyncio.fixture
async def clean_db(postgres_dsn: str) -> AsyncIterator[asyncpg.Pool]:
    """Function-scoped pool. Truncates every table before yielding for full isolation."""
    pool = await asyncpg.create_pool(dsn=postgres_dsn, min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                "TRUNCATE events, identity_signals, sessions, users, daily_store_stats "
                "RESTART IDENTITY CASCADE"
            )
        yield pool
    finally:
        await pool.close()
