from __future__ import annotations

import asyncpg


async def create_pool(dsn: str, min_size: int, max_size: int) -> asyncpg.Pool:
    """Single async connection pool. Constructed once at composition root and injected."""
    return await asyncpg.create_pool(
        dsn=dsn,
        min_size=min_size,
        max_size=max_size,
        command_timeout=30,
    )
