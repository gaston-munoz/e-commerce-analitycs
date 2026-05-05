from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import pytest

from shared.application.ports.event_consumer import BatchOutcome, IncomingMessage
from shared.domain.event import RawEvent
from shared.domain.value_objects import EventType
from shared.infrastructure.messaging.inmemory.factory import InMemoryFactory


def _event(suffix: str) -> RawEvent:
    return RawEvent(
        store_id="store_1",
        event_type=EventType.PAGE_VIEW,
        session_id="sess_1",
        occurred_at=datetime(2024, 1, 15, 10, 23, 45, int(suffix) * 1000, tzinfo=timezone.utc),
        user_ip="10.0.0.1",
        event_object_id=f"/p/{suffix}",
    )


async def _drain(
    consumer, handler, batch_size: int = 10, ms: int = 100, runtime: float = 0.3
) -> None:
    """Run the consumer for a short window so it processes whatever is queued."""
    task = asyncio.create_task(consumer.run(handler, batch_size=batch_size, max_wait_ms=ms))
    await asyncio.sleep(runtime)
    await consumer.stop()
    try:
        await asyncio.wait_for(task, timeout=1.0)
    except asyncio.TimeoutError:
        task.cancel()


@pytest.mark.asyncio
async def test_publisher_consumer_roundtrip() -> None:
    factory = InMemoryFactory()
    publisher = await factory.publisher()
    consumer = await factory.consumer()

    events = [_event("1"), _event("2"), _event("3")]
    await publisher.publish_batch(events)

    received: list[IncomingMessage] = []

    async def handler(messages):
        received.extend(messages)
        return BatchOutcome(acked=[m.message_id for m in messages])

    await _drain(consumer, handler)

    assert len(received) == 3
    payloads = {m.payload for m in received}
    assert len(payloads) == 3  # three distinct serialized bodies


@pytest.mark.asyncio
async def test_poison_pill_does_not_requeue() -> None:
    factory = InMemoryFactory()
    publisher = await factory.publisher()
    consumer = await factory.consumer()

    await publisher.publish(_event("9"))

    seen_message_ids: list[str] = []

    async def handler(messages):
        seen_message_ids.extend(m.message_id for m in messages)
        return BatchOutcome(acked=[], rejected=[m.message_id for m in messages])

    await _drain(consumer, handler)

    # First pass should consume the message; second pass nothing left.
    assert len(seen_message_ids) == 1
    seen_message_ids.clear()
    await _drain(consumer, handler, runtime=0.2)
    assert seen_message_ids == []


@pytest.mark.asyncio
async def test_transient_failure_is_requeued_then_acked() -> None:
    factory = InMemoryFactory()
    publisher = await factory.publisher()
    consumer = await factory.consumer()
    await publisher.publish(_event("5"))

    attempts = 0

    async def handler(messages):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return BatchOutcome(acked=[], rejected=[])  # implicit requeue
        return BatchOutcome(acked=[m.message_id for m in messages])

    await _drain(consumer, handler, runtime=0.4)
    assert attempts >= 2  # at least one requeue + one success
