from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator

import asyncpg

from identity_resolution.domain.signal import IdentitySignal
from shared.domain.errors import RepositoryError


class PostgresIdentityRepository:
    """All operations bind to a single connection — instantiate via `transaction()`
    so the entire resolver pass commits or rolls back atomically.
    """

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def find_user_by_signal(
        self,
        store_id: str,
        signal_type: str,
        signal_value: str,
    ) -> int | None:
        try:
            row = await self._conn.fetchrow(
                """
                SELECT user_id FROM identity_signals
                WHERE store_id = $1 AND signal_type = $2 AND signal_value = $3
                LIMIT 1
                """,
                store_id,
                signal_type,
                signal_value,
            )
            return row["user_id"] if row else None
        except asyncpg.PostgresError as exc:
            raise RepositoryError(f"find_user_by_signal failed: {exc}") from exc

    async def find_user_by_session(self, store_id: str, session_id: str) -> int | None:
        try:
            row = await self._conn.fetchrow(
                "SELECT user_id FROM sessions WHERE store_id = $1 AND session_id = $2",
                store_id,
                session_id,
            )
            return row["user_id"] if row else None
        except asyncpg.PostgresError as exc:
            raise RepositoryError(f"find_user_by_session failed: {exc}") from exc

    async def create_user(self, store_id: str) -> int:
        try:
            row = await self._conn.fetchrow(
                "INSERT INTO users (store_id) VALUES ($1) RETURNING id",
                store_id,
            )
            return row["id"]
        except asyncpg.PostgresError as exc:
            raise RepositoryError(f"create_user failed: {exc}") from exc

    async def upsert_session(
        self,
        store_id: str,
        session_id: str,
        user_id: int,
        first_seen,
        last_seen,
    ) -> None:
        try:
            await self._conn.execute(
                """
                INSERT INTO sessions (session_id, store_id, user_id, first_seen, last_seen)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (session_id, store_id) DO UPDATE SET
                    user_id    = EXCLUDED.user_id,
                    first_seen = LEAST(sessions.first_seen, EXCLUDED.first_seen),
                    last_seen  = GREATEST(sessions.last_seen, EXCLUDED.last_seen)
                """,
                session_id,
                store_id,
                user_id,
                first_seen,
                last_seen,
            )
        except asyncpg.PostgresError as exc:
            raise RepositoryError(f"upsert_session failed: {exc}") from exc

    async def upsert_signal(self, signal: IdentitySignal, user_id: int) -> None:
        try:
            await self._conn.execute(
                """
                INSERT INTO identity_signals
                    (store_id, signal_type, signal_value, session_id, user_id)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (store_id, signal_type, signal_value, session_id)
                DO UPDATE SET user_id = EXCLUDED.user_id
                """,
                signal.store_id,
                signal.signal_type.value,
                signal.signal_value,
                signal.session_id,
                user_id,
            )
        except asyncpg.PostgresError as exc:
            raise RepositoryError(f"upsert_signal failed: {exc}") from exc

    async def merge_users(self, loser_id: int, winner_id: int) -> None:
        if loser_id == winner_id:
            return
        try:
            await self._conn.execute(
                "UPDATE sessions SET user_id = $1 WHERE user_id = $2",
                winner_id,
                loser_id,
            )
            await self._conn.execute(
                "UPDATE identity_signals SET user_id = $1 WHERE user_id = $2",
                winner_id,
                loser_id,
            )
            await self._conn.execute("DELETE FROM users WHERE id = $1", loser_id)
        except asyncpg.PostgresError as exc:
            raise RepositoryError(f"merge_users failed: {exc}") from exc


def transactional_repo_factory(pool: asyncpg.Pool):
    @asynccontextmanager
    async def factory() -> AsyncIterator[PostgresIdentityRepository]:
        async with pool.acquire() as conn:
            async with conn.transaction():
                yield PostgresIdentityRepository(conn)

    return factory
