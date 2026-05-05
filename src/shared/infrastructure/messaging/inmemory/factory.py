from __future__ import annotations

import asyncio
import json
from collections import deque
from typing import Sequence

from shared.application.ports.event_consumer import (
    BatchHandler,
    BatchOutcome,
    IncomingMessage,
)
from shared.domain.event import RawEvent


class _SharedQueue:
    """Tiny in-process queue backing the in-memory broker — used for tests."""

    def __init__(self) -> None:
        self.items: deque[bytes] = deque()
        self.lock = asyncio.Lock()


class _InMemoryPublisher:
    def __init__(self, queue: _SharedQueue) -> None:
        self._queue = queue

    async def publish(self, event: RawEvent) -> None:
        async with self._queue.lock:
            self._queue.items.append(_serialize(event))

    async def publish_batch(self, events: Sequence[RawEvent]) -> None:
        async with self._queue.lock:
            for event in events:
                self._queue.items.append(_serialize(event))

    async def close(self) -> None:
        return None


class _InMemoryConsumer:
    def __init__(self, queue: _SharedQueue) -> None:
        self._queue = queue
        self._stopped = False
        self._counter = 0

    async def run(self, handler: BatchHandler, batch_size: int, max_wait_ms: int) -> None:
        while not self._stopped:
            batch: list[tuple[str, bytes]] = []
            async with self._queue.lock:
                while self._queue.items and len(batch) < batch_size:
                    self._counter += 1
                    batch.append((str(self._counter), self._queue.items.popleft()))
            if not batch:
                await asyncio.sleep(max_wait_ms / 1000)
                continue
            envelopes = [IncomingMessage(message_id=mid, payload=body) for mid, body in batch]
            outcome: BatchOutcome = await handler(envelopes)
            requeue_ids = (
                {env.message_id for env in envelopes} - set(outcome.acked) - set(outcome.rejected)
            )
            if requeue_ids:
                async with self._queue.lock:
                    for mid, body in batch:
                        if mid in requeue_ids:
                            self._queue.items.appendleft(body)

    async def stop(self) -> None:
        self._stopped = True

    async def close(self) -> None:
        return None


def _serialize(event: RawEvent) -> bytes:
    return json.dumps(
        {
            "event_uuid": str(event.event_uuid),
            "store_id": event.store_id,
            "event_type": event.event_type.value,
            "session_id": event.session_id,
            "occurred_at": event.occurred_at.isoformat(),
            "user_ip": event.user_ip,
            "event_object_id": event.event_object_id,
        }
    ).encode("utf-8")


class InMemoryFactory:
    def __init__(self) -> None:
        self._queue = _SharedQueue()

    async def setup_topology(self) -> None:
        return None

    async def publisher(self) -> _InMemoryPublisher:
        return _InMemoryPublisher(self._queue)

    async def consumer(self) -> _InMemoryConsumer:
        return _InMemoryConsumer(self._queue)

    async def close(self) -> None:
        return None
