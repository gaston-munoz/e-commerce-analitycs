from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from aggregation.adapters.outbound.postgres_stats_repository import (
    PostgresStatsRepository,
)


async def _seed(conn, store_id: str, day_dt: datetime) -> None:
    """Insert a small fixed funnel: 2 sessions, 1 user, 2 page_views,
    1 add_to_cart, 1 checkout_start, 1 checkout_success."""
    user_id = await conn.fetchval("INSERT INTO users (store_id) VALUES ($1) RETURNING id", store_id)
    for sid in ("s1", "s2"):
        await conn.execute(
            "INSERT INTO sessions (session_id, store_id, user_id, first_seen, last_seen) "
            "VALUES ($1, $2, $3, $4, $4)",
            sid,
            store_id,
            user_id,
            day_dt,
        )

    rows = [
        ("s1", "page_view", "/p", day_dt),
        ("s1", "page_view", "/q", day_dt),
        ("s1", "add_to_cart", "prod_1", day_dt),
        ("s2", "checkout_start", "co_1", day_dt),
        ("s2", "checkout_success", "co_1", day_dt),
    ]
    for sid, etype, oid, ts in rows:
        await conn.execute(
            """
            INSERT INTO events
                (event_uuid, store_id, event_type, session_id, occurred_at, user_ip, event_object_id)
            VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, $6)
            """,
            store_id,
            etype,
            sid,
            ts,
            "10.0.0.1",
            oid,
        )


@pytest.mark.asyncio
async def test_recompute_days_aggregates_correctly(clean_db) -> None:
    day_dt = datetime(2024, 3, 10, 12, 0, 0, tzinfo=timezone.utc)
    async with clean_db.acquire() as conn:
        await _seed(conn, "store_S", day_dt)

    repo = PostgresStatsRepository(clean_db)
    await repo.recompute_days([day_dt.date()])

    async with clean_db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM daily_store_stats WHERE store_id = $1 AND day = $2",
            "store_S",
            day_dt.date(),
        )

    assert row is not None
    assert row["unique_users"] == 1
    assert row["sessions"] == 2
    assert row["page_views"] == 2
    assert row["add_to_carts"] == 1
    assert row["checkouts_started"] == 1
    assert row["checkouts_completed"] == 1


@pytest.mark.asyncio
async def test_recompute_is_idempotent(clean_db) -> None:
    day_dt = datetime(2024, 3, 11, 12, 0, 0, tzinfo=timezone.utc)
    async with clean_db.acquire() as conn:
        await _seed(conn, "store_T", day_dt)

    repo = PostgresStatsRepository(clean_db)
    await repo.recompute_days([day_dt.date()])
    await repo.recompute_days([day_dt.date()])  # second pass must produce the same row

    async with clean_db.acquire() as conn:
        rows = await conn.fetch("SELECT * FROM daily_store_stats WHERE store_id = $1", "store_T")
    assert len(rows) == 1
    assert rows[0]["page_views"] == 2
