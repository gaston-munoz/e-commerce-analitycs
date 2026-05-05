from __future__ import annotations

from datetime import date
from typing import Protocol


class StatsRepository(Protocol):
    async def recompute_days(self, days: list[date]) -> int: ...

    async def days_with_recent_events(self, since_seconds: int) -> list[date]: ...
