from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

import pytest

from event_consumer.adapters.outbound.postgres_event_repository import (
    PostgresEventRepository,
)
from event_consumer.application.use_cases.persist_batch import PersistBatch
from identity_resolution.adapters.outbound.postgres_event_reader import (
    PostgresUnprocessedEventsReader,
)
from identity_resolution.adapters.outbound.postgres_identity_repository import (
    transactional_repo_factory,
)
from identity_resolution.application.use_cases.resolve_identities import ResolveIdentities
from ingestion.application.use_cases.ingest_event import IngestEvent
from ingestion.domain.validators import EventBuilder
from shared.infrastructure.messaging.inmemory.factory import InMemoryFactory


def _payload(session: str, etype: str, ip: str, object_id: str, ms: int) -> dict:
    return {
        "store_id": "store_E2E",
        "event_type": etype,
        "session_id": session,
        "timestamp": datetime(2024, 4, 1, 12, 0, 0, ms * 1000, tzinfo=timezone.utc).isoformat(),
        "user_ip": ip,
        "event_object_id": object_id,
    }


@pytest.mark.asyncio
async def test_full_pipeline_ingest_then_persist_then_resolve(clean_db) -> None:
    log = logging.getLogger("e2e-test")
    factory = InMemoryFactory()
    publisher = await factory.publisher()
    consumer = await factory.consumer()

    ingest = IngestEvent(publisher=publisher, builder=EventBuilder(), log=log)

    # Two sessions sharing an IP and a third linked via a checkout — all three
    # must collapse into one canonical user after the identity worker runs.
    payloads = [
        _payload("sess_A", "page_view", "1.2.3.4", "/products", 1),
        _payload("sess_B", "page_view", "1.2.3.4", "/products", 2),
        _payload("sess_B", "checkout_start", "1.2.3.4", "checkout_X", 3),
        _payload("sess_C", "checkout_success", "9.9.9.9", "checkout_X", 4),
    ]
    for p in payloads:
        await ingest(p)

    # Drive the consumer just long enough to drain the queue.
    repo = PostgresEventRepository(clean_db)
    handler = PersistBatch(repo=repo, log=log)
    consumer_task = asyncio.create_task(
        consumer.run(handler=handler, batch_size=10, max_wait_ms=100)
    )
    await asyncio.sleep(0.4)
    await consumer.stop()
    try:
        await asyncio.wait_for(consumer_task, timeout=1.0)
    except asyncio.TimeoutError:
        consumer_task.cancel()

    async with clean_db.acquire() as conn:
        events_in_db = await conn.fetchval("SELECT COUNT(*) FROM events")
    assert events_in_db == 4

    # Run one identity resolution pass.
    reader = PostgresUnprocessedEventsReader(clean_db)
    resolver = ResolveIdentities(
        reader=reader, repo_factory=transactional_repo_factory(clean_db), log=log
    )
    processed = await resolver(batch_size=100)
    assert processed == 4

    async with clean_db.acquire() as conn:
        users = await conn.fetchval("SELECT COUNT(*) FROM users WHERE store_id = 'store_E2E'")
        sessions = await conn.fetchval(
            "SELECT COUNT(DISTINCT session_id) FROM sessions WHERE store_id = 'store_E2E'"
        )
        distinct_user_ids = await conn.fetchval(
            "SELECT COUNT(DISTINCT user_id) FROM sessions WHERE store_id = 'store_E2E'"
        )
        unprocessed = await conn.fetchval("SELECT COUNT(*) FROM events WHERE processed = FALSE")

    # All three sessions belong to the same canonical user (transitive merge).
    assert users == 1
    assert sessions == 3
    assert distinct_user_ids == 1
    assert unprocessed == 0


@pytest.mark.asyncio
async def test_consumer_dedups_replayed_message(clean_db) -> None:
    log = logging.getLogger("e2e-dedup-test")
    factory = InMemoryFactory()
    publisher = await factory.publisher()
    consumer = await factory.consumer()

    p = _payload("sess_D", "page_view", "5.5.5.5", "/dup", 1)
    builder = EventBuilder()
    event = builder.build(p)

    # Same logical event published twice → identical event_uuid.
    await publisher.publish(event)
    await publisher.publish(event)

    repo = PostgresEventRepository(clean_db)
    handler = PersistBatch(repo=repo, log=log)
    task = asyncio.create_task(consumer.run(handler=handler, batch_size=10, max_wait_ms=100))
    await asyncio.sleep(0.3)
    await consumer.stop()
    try:
        await asyncio.wait_for(task, timeout=1.0)
    except asyncio.TimeoutError:
        task.cancel()

    async with clean_db.acquire() as conn:
        rows = await conn.fetchval(
            "SELECT COUNT(*) FROM events WHERE event_uuid = $1", event.event_uuid
        )
    assert rows == 1
