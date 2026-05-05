from __future__ import annotations

from reporting.application.ports.journey_query import Journey, JourneyQuery


class GetJourney:
    def __init__(self, query: JourneyQuery) -> None:
        self._query = query

    async def __call__(self, checkout_id: str) -> Journey | None:
        return await self._query.by_checkout(checkout_id)
