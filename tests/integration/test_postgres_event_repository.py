from __future__ import annotations

from datetime import datetime, timezone

import pytest

from event_consumer.adapters.outbound.postgres_event_repository import (
    PostgresEventRepository,
)
from shared.domain.event import RawEvent
from shared.domain.value_objects import EventType


def _event(idx: int) -> RawEvent:
    return RawEvent(
        store_id="store_X",
        event_type=EventType.PAGE_VIEW,
        session_id=f"sess_{idx}",
        occurred_at=datetime(2024, 1, 15, 10, 23, 45, idx * 1000, tzinfo=timezone.utc),
        user_ip="10.0.0.1",
        event_object_id="/products",
    )


@pytest.mark.asyncio
async def test_insert_batch_writes_rows(clean_db) -> None:
    repo = PostgresEventRepository(clean_db)
    result = await repo.insert_batch([_event(1), _event(2), _event(3)])

    assert result.requested == 3
    assert result.inserted == 3
    async with clean_db.acquire() as conn:
        count = await conn.fetchval("SELECT COUNT(*) FROM events")
    assert count == 3


@pytest.mark.asyncio
async def test_dedup_via_event_uuid(clean_db) -> None:
    """Same logical event published twice → one row, second insert reports inserted=0."""
    repo = PostgresEventRepository(clean_db)
    event = _event(1)

    first = await repo.insert_batch([event])
    second = await repo.insert_batch([event])  # identical content → identical UUID

    assert first.inserted == 1
    assert second.inserted == 0
    async with clean_db.acquire() as conn:
        count = await conn.fetchval(
            "SELECT COUNT(*) FROM events WHERE event_uuid = $1", event.event_uuid
        )
    assert count == 1


@pytest.mark.asyncio
async def test_mixed_batch_with_duplicate(clean_db) -> None:
    repo = PostgresEventRepository(clean_db)
    e1, e2 = _event(1), _event(2)

    result = await repo.insert_batch([e1, e2, e1])

    assert result.requested == 3
    assert result.inserted == 2  # e1 deduped on second insert
