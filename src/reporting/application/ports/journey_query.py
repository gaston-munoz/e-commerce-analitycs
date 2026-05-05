from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol


@dataclass(frozen=True, slots=True)
class JourneyEvent:
    event_type: str
    object_id: str
    occurred_at: datetime


@dataclass(frozen=True, slots=True)
class JourneySession:
    session_id: str
    first_seen: datetime
    last_seen: datetime
    events: list[JourneyEvent]


@dataclass(frozen=True, slots=True)
class Journey:
    checkout_id: str
    store_id: str
    conversion_date: datetime
    sessions: list[JourneySession]


class JourneyQuery(Protocol):
    async def by_checkout(self, checkout_id: str) -> Journey | None: ...
