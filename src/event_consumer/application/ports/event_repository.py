from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, Sequence

from shared.domain.event import RawEvent


@dataclass(frozen=True, slots=True)
class InsertResult:
    requested: int
    inserted: int  # excludes rows skipped by ON CONFLICT (duplicates)


class EventRepository(Protocol):
    async def insert_batch(self, events: Sequence[RawEvent]) -> InsertResult: ...
