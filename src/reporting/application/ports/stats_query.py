from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Protocol


@dataclass(frozen=True, slots=True)
class DailyFunnelRow:
    day: date
    unique_users: int
    sessions: int
    page_views: int
    add_to_carts: int
    checkouts_started: int
    checkouts_completed: int


class StatsQuery(Protocol):
    async def funnel(
        self,
        store_id: str,
        date_from: date,
        date_to: date,
    ) -> list[DailyFunnelRow]: ...
