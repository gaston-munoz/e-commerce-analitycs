from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from reporting.adapters.repositories.postgres_journey_query import PostgresJourneyQuery


_BASE = datetime(2024, 1, 15, 8, 0, 0, tzinfo=timezone.utc)


async def _seed_journey(conn) -> None:
    user_id = await conn.fetchval("INSERT INTO users (store_id) VALUES ('store_J') RETURNING id")

    # Three sessions in chronological order; the last one converts.
    sessions = [
        ("sess_111", _BASE, _BASE + timedelta(minutes=15)),
        ("sess_222", _BASE + timedelta(hours=1), _BASE + timedelta(hours=1, minutes=45)),
        ("sess_333", _BASE + timedelta(hours=2), _BASE + timedelta(hours=2, minutes=30)),
    ]
    for sid, first, last in sessions:
        await conn.execute(
            "INSERT INTO sessions (session_id, store_id, user_id, first_seen, last_seen) "
            "VALUES ($1, 'store_J', $2, $3, $4)",
            sid,
            user_id,
            first,
            last,
        )

    events = [
        ("sess_111", "page_view", "/products", _BASE),
        ("sess_111", "page_view", "/products/electronics", _BASE + timedelta(minutes=10)),
        ("sess_222", "add_to_cart", "prod_456", _BASE + timedelta(hours=1, minutes=30)),
        ("sess_333", "page_view", "/cart", _BASE + timedelta(hours=2)),
        ("sess_333", "checkout_start", "checkout_J", _BASE + timedelta(hours=2, minutes=15)),
        ("sess_333", "checkout_success", "checkout_J", _BASE + timedelta(hours=2, minutes=30)),
    ]
    for sid, etype, oid, ts in events:
        await conn.execute(
            """
            INSERT INTO events
                (event_uuid, store_id, event_type, session_id, occurred_at, user_ip, event_object_id)
            VALUES (gen_random_uuid(), 'store_J', $1, $2, $3, '10.0.0.5', $4)
            """,
            etype,
            sid,
            ts,
            oid,
        )

    await conn.execute(
        """
        INSERT INTO identity_signals (store_id, signal_type, signal_value, session_id, user_id)
        VALUES ('store_J', 'checkout_id', 'checkout_J', 'sess_333', $1)
        """,
        user_id,
    )


@pytest.mark.asyncio
async def test_journey_returns_ordered_sessions_with_their_events(clean_db) -> None:
    async with clean_db.acquire() as conn:
        await _seed_journey(conn)

    journey = await PostgresJourneyQuery(clean_db).by_checkout("checkout_J")

    assert journey is not None
    assert journey.store_id == "store_J"
    assert [s.session_id for s in journey.sessions] == ["sess_111", "sess_222", "sess_333"]
    assert [e.event_type for e in journey.sessions[2].events] == [
        "page_view",
        "checkout_start",
        "checkout_success",
    ]


@pytest.mark.asyncio
async def test_journey_unknown_checkout_returns_none(clean_db) -> None:
    journey = await PostgresJourneyQuery(clean_db).by_checkout("does_not_exist")
    assert journey is None
