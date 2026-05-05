from __future__ import annotations

from typing import Protocol, Sequence

from shared.domain.event import RawEvent


class EventPublisher(Protocol):
    """Outbound port — driven adapter that pushes events onto the broker."""

    async def publish(self, event: RawEvent) -> None: ...

    async def publish_batch(self, events: Sequence[RawEvent]) -> None: ...

    async def close(self) -> None: ...
