from __future__ import annotations

from dataclasses import dataclass, field
from typing import Awaitable, Callable, Protocol, Sequence


@dataclass(frozen=True, slots=True)
class IncomingMessage:
    """Broker-agnostic envelope handed to the application layer."""

    message_id: str
    payload: bytes


@dataclass(frozen=True, slots=True)
class BatchOutcome:
    """How the application wants the broker to settle a batch.

    - acked:    permanently remove (success)
    - rejected: send to DLQ (poison pill, will never succeed on retry)
    - anything not in either list → implicit requeue (transient failure)
    """

    acked: list[str] = field(default_factory=list)
    rejected: list[str] = field(default_factory=list)


BatchHandler = Callable[[Sequence[IncomingMessage]], Awaitable[BatchOutcome]]


class EventConsumer(Protocol):
    """Inbound driving port for the consumer worker.

    The adapter owns the pull loop, batching, and ACK/NACK semantics. The
    application only sees `IncomingMessage` and returns `BatchOutcome`.
    """

    async def run(
        self,
        handler: BatchHandler,
        batch_size: int,
        max_wait_ms: int,
    ) -> None: ...

    async def stop(self) -> None: ...

    async def close(self) -> None: ...
