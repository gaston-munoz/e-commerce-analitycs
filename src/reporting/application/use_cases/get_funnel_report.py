from __future__ import annotations

from datetime import date

from reporting.application.ports.stats_query import DailyFunnelRow, StatsQuery
from shared.domain.errors import DomainError


class InvalidDateRange(DomainError):
    pass


class GetFunnelReport:
    """Reads exclusively from the pre-aggregated `daily_store_stats` table."""

    def __init__(self, query: StatsQuery) -> None:
        self._query = query

    async def __call__(
        self,
        store_id: str,
        date_from: date,
        date_to: date,
    ) -> list[DailyFunnelRow]:
        if date_from > date_to:
            raise InvalidDateRange("`from` must be <= `to`")
        if (date_to - date_from).days > 366:
            raise InvalidDateRange("date range is capped at 366 days")
        return await self._query.funnel(store_id, date_from, date_to)
