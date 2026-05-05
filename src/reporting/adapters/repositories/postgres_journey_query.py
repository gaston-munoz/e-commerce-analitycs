from __future__ import annotations

from collections import defaultdict

import asyncpg

from reporting.application.ports.journey_query import (
    Journey,
    JourneyEvent,
    JourneySession,
)
from shared.domain.errors import RepositoryError

# Step 1: locate the canonical user via the checkout signal.
_USER_BY_CHECKOUT_SQL = """
SELECT user_id, store_id
FROM identity_signals
WHERE signal_type = 'checkout_id' AND signal_value = $1
LIMIT 1
"""

# Step 2: anchor the conversion's timestamp.
_CHECKOUT_TIMESTAMP_SQL = """
SELECT MIN(occurred_at) AS conversion_at
FROM events
WHERE event_type = 'checkout_success'
  AND event_object_id = $1
  AND store_id = $2
"""

# Step 3: every session of that user up to (and including) the conversion.
_SESSIONS_SQL = """
SELECT session_id, first_seen, last_seen
FROM sessions
WHERE user_id = $1 AND store_id = $2 AND first_seen <= $3
ORDER BY first_seen
"""

# Step 4: events scoped to those sessions — bounded by the user's history, not the table.
_EVENTS_SQL = """
SELECT session_id, event_type, event_object_id, occurred_at
FROM events
WHERE store_id = $1
  AND session_id = ANY($2::TEXT[])
  AND occurred_at <= $3
ORDER BY occurred_at
"""


class PostgresJourneyQuery:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def by_checkout(self, checkout_id: str) -> Journey | None:
        try:
            async with self._pool.acquire() as conn:
                user_row = await conn.fetchrow(_USER_BY_CHECKOUT_SQL, checkout_id)
                if user_row is None:
                    return None
                store_id: str = user_row["store_id"]
                user_id: int = user_row["user_id"]

                conv_row = await conn.fetchrow(_CHECKOUT_TIMESTAMP_SQL, checkout_id, store_id)
                if conv_row is None or conv_row["conversion_at"] is None:
                    return None
                conversion_at = conv_row["conversion_at"]

                session_rows = await conn.fetch(_SESSIONS_SQL, user_id, store_id, conversion_at)
                if not session_rows:
                    return Journey(
                        checkout_id=checkout_id,
                        store_id=store_id,
                        conversion_date=conversion_at,
                        sessions=[],
                    )
                session_ids = [r["session_id"] for r in session_rows]
                event_rows = await conn.fetch(_EVENTS_SQL, store_id, session_ids, conversion_at)
        except (asyncpg.PostgresError, OSError) as exc:
            raise RepositoryError(f"journey query failed: {exc}") from exc

        return _build_journey(checkout_id, store_id, conversion_at, session_rows, event_rows)


def _build_journey(
    checkout_id: str,
    store_id: str,
    conversion_at,
    session_rows,
    event_rows,
) -> Journey:
    by_session: dict[str, list[JourneyEvent]] = defaultdict(list)
    for r in event_rows:
        by_session[r["session_id"]].append(
            JourneyEvent(
                event_type=r["event_type"],
                object_id=r["event_object_id"],
                occurred_at=r["occurred_at"],
            )
        )
    sessions = [
        JourneySession(
            session_id=r["session_id"],
            first_seen=r["first_seen"],
            last_seen=r["last_seen"],
            events=by_session.get(r["session_id"], []),
        )
        for r in session_rows
    ]
    return Journey(
        checkout_id=checkout_id,
        store_id=store_id,
        conversion_date=conversion_at,
        sessions=sessions,
    )
