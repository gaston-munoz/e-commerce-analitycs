from __future__ import annotations

from datetime import date

import asyncpg

from shared.domain.errors import RepositoryError

_DAYS_WITH_RECENT_EVENTS_SQL = """
SELECT DISTINCT (occurred_at AT TIME ZONE 'UTC')::date AS day
FROM events
WHERE ingested_at >= NOW() - ($1::INT * INTERVAL '1 second')
"""

# Aggregates events JOINed against sessions so unique_users counts canonical users.
# Sessions without a user_id (identity worker hasn't caught up yet) are excluded
# from `unique_users` but still included in `sessions` via the LEFT JOIN.
_RECOMPUTE_DAY_SQL = """
INSERT INTO daily_store_stats (
    store_id, day,
    unique_users, sessions,
    page_views, add_to_carts, checkouts_started, checkouts_completed
)
SELECT
    e.store_id,
    (e.occurred_at AT TIME ZONE 'UTC')::date AS day,
    COUNT(DISTINCT s.user_id) FILTER (WHERE s.user_id IS NOT NULL)        AS unique_users,
    COUNT(DISTINCT e.session_id)                                          AS sessions,
    COUNT(*) FILTER (WHERE e.event_type = 'page_view')                    AS page_views,
    COUNT(*) FILTER (WHERE e.event_type = 'add_to_cart')                  AS add_to_carts,
    COUNT(*) FILTER (WHERE e.event_type = 'checkout_start')               AS checkouts_started,
    COUNT(*) FILTER (WHERE e.event_type = 'checkout_success')             AS checkouts_completed
FROM events e
LEFT JOIN sessions s
    ON s.session_id = e.session_id AND s.store_id = e.store_id
WHERE (e.occurred_at AT TIME ZONE 'UTC')::date = ANY($1::DATE[])
GROUP BY e.store_id, (e.occurred_at AT TIME ZONE 'UTC')::date
ON CONFLICT (store_id, day) DO UPDATE SET
    unique_users        = EXCLUDED.unique_users,
    sessions            = EXCLUDED.sessions,
    page_views          = EXCLUDED.page_views,
    add_to_carts        = EXCLUDED.add_to_carts,
    checkouts_started   = EXCLUDED.checkouts_started,
    checkouts_completed = EXCLUDED.checkouts_completed,
    updated_at          = NOW()
"""


class PostgresStatsRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def days_with_recent_events(self, since_seconds: int) -> list[date]:
        try:
            async with self._pool.acquire() as conn:
                rows = await conn.fetch(_DAYS_WITH_RECENT_EVENTS_SQL, since_seconds)
                return [r["day"] for r in rows]
        except (asyncpg.PostgresError, OSError) as exc:
            raise RepositoryError(f"days_with_recent_events failed: {exc}") from exc

    async def recompute_days(self, days: list[date]) -> int:
        if not days:
            return 0
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    result = await conn.execute(_RECOMPUTE_DAY_SQL, days)
                    # Result format: "INSERT 0 N" — split to get the row count.
                    parts = result.split()
                    return int(parts[-1]) if parts and parts[-1].isdigit() else 0
        except (asyncpg.PostgresError, OSError) as exc:
            raise RepositoryError(f"recompute_days failed: {exc}") from exc
