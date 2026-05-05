from __future__ import annotations

import asyncpg

from identity_resolution.domain.signal import EventSnapshot
from shared.domain.errors import RepositoryError
from shared.domain.value_objects import EventType

_FETCH_SQL = """
SELECT id, store_id, event_type, session_id, occurred_at, host(user_ip) AS user_ip, event_object_id
FROM events
WHERE processed = FALSE
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED
"""

_MARK_SQL = """
UPDATE events
SET processed = TRUE
WHERE id = ANY($1::BIGINT[])
"""


class PostgresUnprocessedEventsReader:
    """Reads in a single autonomous transaction per call.

    `FOR UPDATE SKIP LOCKED` lets multiple identity workers run safely against
    the same table without re-processing each other's rows.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def fetch(self, limit: int) -> list[EventSnapshot]:
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    rows = await conn.fetch(_FETCH_SQL, limit)
                    return [_to_snapshot(r) for r in rows]
        except (asyncpg.PostgresError, OSError) as exc:
            raise RepositoryError(f"unprocessed events fetch failed: {exc}") from exc

    async def mark_processed(self, event_ids: list[int]) -> None:
        if not event_ids:
            return
        try:
            async with self._pool.acquire() as conn:
                await conn.execute(_MARK_SQL, event_ids)
        except (asyncpg.PostgresError, OSError) as exc:
            raise RepositoryError(f"events mark_processed failed: {exc}") from exc


def _to_snapshot(row: asyncpg.Record) -> EventSnapshot:
    return EventSnapshot(
        id=row["id"],
        store_id=row["store_id"],
        event_type=EventType.from_string(row["event_type"]),
        session_id=row["session_id"],
        occurred_at=row["occurred_at"],
        user_ip=row["user_ip"],
        event_object_id=row["event_object_id"],
    )
