from __future__ import annotations

from typing import Sequence

import asyncpg

from event_consumer.application.ports.event_repository import InsertResult
from shared.domain.errors import RepositoryError
from shared.domain.event import RawEvent

_INSERT_SQL = """
INSERT INTO events (
    event_uuid, store_id, event_type, session_id,
    occurred_at, user_ip, event_object_id
)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_uuid) DO NOTHING
"""


class PostgresEventRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def insert_batch(self, events: Sequence[RawEvent]) -> InsertResult:
        if not events:
            return InsertResult(requested=0, inserted=0)
        records = [_to_record(e) for e in events]
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    # executemany returns no count; use a temp tracking pattern.
                    # We get inserted count via xmax trick on RETURNING.
                    inserted = 0
                    for record in records:
                        row = await conn.fetchrow(_INSERT_SQL + " RETURNING 1", *record)
                        if row is not None:
                            inserted += 1
            return InsertResult(requested=len(records), inserted=inserted)
        except (asyncpg.PostgresError, OSError) as exc:
            raise RepositoryError(f"events insert failed: {exc}") from exc


def _to_record(e: RawEvent) -> tuple:
    return (
        e.event_uuid,
        e.store_id,
        e.event_type.value,
        e.session_id,
        e.occurred_at,
        e.user_ip,
        e.event_object_id,
    )
