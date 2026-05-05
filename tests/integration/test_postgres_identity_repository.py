from __future__ import annotations

from datetime import datetime, timezone

import pytest

from identity_resolution.adapters.outbound.postgres_identity_repository import (
    PostgresIdentityRepository,
)
from identity_resolution.domain.signal import IdentitySignal
from shared.domain.value_objects import SignalType

_NOW = datetime(2024, 1, 15, 10, 23, 45, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_create_user_and_lookup_via_signal(clean_db) -> None:
    async with clean_db.acquire() as conn:
        async with conn.transaction():
            repo = PostgresIdentityRepository(conn)
            user_id = await repo.create_user("store_A")
            assert user_id > 0

            await repo.upsert_session(
                store_id="store_A",
                session_id="sess_1",
                user_id=user_id,
                first_seen=_NOW,
                last_seen=_NOW,
            )
            await repo.upsert_signal(
                IdentitySignal(
                    store_id="store_A",
                    signal_type=SignalType.IP,
                    signal_value="1.2.3.4",
                    session_id="sess_1",
                    occurred_at=_NOW,
                ),
                user_id=user_id,
            )
            found = await repo.find_user_by_signal("store_A", "ip", "1.2.3.4")
            via_session = await repo.find_user_by_session("store_A", "sess_1")

    assert found == user_id
    assert via_session == user_id


@pytest.mark.asyncio
async def test_merge_users_moves_all_references_and_deletes_loser(clean_db) -> None:
    async with clean_db.acquire() as conn:
        async with conn.transaction():
            repo = PostgresIdentityRepository(conn)
            winner = await repo.create_user("store_B")
            loser = await repo.create_user("store_B")

            for sid, user in [("sess_w", winner), ("sess_l", loser)]:
                await repo.upsert_session("store_B", sid, user, _NOW, _NOW)
                await repo.upsert_signal(
                    IdentitySignal(
                        store_id="store_B",
                        signal_type=SignalType.IP,
                        signal_value=f"ip_{sid}",
                        session_id=sid,
                        occurred_at=_NOW,
                    ),
                    user_id=user,
                )

            await repo.merge_users(loser_id=loser, winner_id=winner)

    async with clean_db.acquire() as conn:
        loser_remaining = await conn.fetchval("SELECT COUNT(*) FROM users WHERE id = $1", loser)
        sessions_on_winner = await conn.fetchval(
            "SELECT COUNT(*) FROM sessions WHERE user_id = $1", winner
        )
        signals_on_winner = await conn.fetchval(
            "SELECT COUNT(*) FROM identity_signals WHERE user_id = $1", winner
        )

    assert loser_remaining == 0
    assert sessions_on_winner == 2
    assert signals_on_winner == 2
