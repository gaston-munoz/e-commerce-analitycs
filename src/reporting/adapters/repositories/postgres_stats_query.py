from __future__ import annotations

from datetime import date

import asyncpg

from reporting.application.ports.stats_query import DailyFunnelRow
from shared.domain.errors import RepositoryError

_FUNNEL_SQL = """
SELECT day, unique_users, sessions, page_views, add_to_carts,
       checkouts_started, checkouts_completed
FROM daily_store_stats
WHERE store_id = $1
  AND day BETWEEN $2 AND $3
ORDER BY day
"""


class PostgresStatsQuery:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def funnel(
        self,
        store_id: str,
        date_from: date,
        date_to: date,
    ) -> list[DailyFunnelRow]:
        try:
            async with self._pool.acquire() as conn:
                rows = await conn.fetch(_FUNNEL_SQL, store_id, date_from, date_to)
        except (asyncpg.PostgresError, OSError) as exc:
            raise RepositoryError(f"funnel query failed: {exc}") from exc
        return [
            DailyFunnelRow(
                day=r["day"],
                unique_users=r["unique_users"],
                sessions=r["sessions"],
                page_views=r["page_views"],
                add_to_carts=r["add_to_carts"],
                checkouts_started=r["checkouts_started"],
                checkouts_completed=r["checkouts_completed"],
            )
            for r in rows
        ]
