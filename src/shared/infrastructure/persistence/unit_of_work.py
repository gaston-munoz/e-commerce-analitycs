from __future__ import annotations

from typing import Optional

import asyncpg


class PostgresUnitOfWork:
    """Acquires a connection from the pool, opens a transaction on enter,
    commits on clean exit, rolls back on exception.

    Repositories that need to share a transaction take the bound `connection`.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._conn: Optional[asyncpg.Connection] = None
        self._tx: Optional[asyncpg.connection.transaction.Transaction] = None

    @property
    def connection(self) -> asyncpg.Connection:
        if self._conn is None:
            raise RuntimeError("UnitOfWork is not active")
        return self._conn

    async def __aenter__(self) -> "PostgresUnitOfWork":
        self._conn = await self._pool.acquire()
        self._tx = self._conn.transaction()
        await self._tx.start()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        try:
            if exc is None:
                await self._tx.commit()  # type: ignore[union-attr]
            else:
                await self._tx.rollback()  # type: ignore[union-attr]
        finally:
            await self._pool.release(self._conn)  # type: ignore[arg-type]
            self._conn = None
            self._tx = None

    async def commit(self) -> None:
        # Explicit commit is rarely needed; __aexit__ handles the common path.
        if self._tx is not None:
            await self._tx.commit()
            self._tx = self._conn.transaction()  # type: ignore[union-attr]
            await self._tx.start()

    async def rollback(self) -> None:
        if self._tx is not None:
            await self._tx.rollback()
            self._tx = self._conn.transaction()  # type: ignore[union-attr]
            await self._tx.start()
