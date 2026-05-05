from __future__ import annotations

from typing import Protocol

from identity_resolution.domain.signal import EventSnapshot


class UnprocessedEventsReader(Protocol):
    async def fetch(self, limit: int) -> list[EventSnapshot]: ...

    async def mark_processed(self, event_ids: list[int]) -> None: ...
