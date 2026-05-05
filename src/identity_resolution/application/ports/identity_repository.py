from __future__ import annotations

from typing import Protocol

from identity_resolution.domain.signal import IdentitySignal


class IdentityRepository(Protocol):
    """All identity-graph mutations live behind this port. The use case
    passes a single connection through so the entire pass is one transaction.
    """

    async def find_user_by_signal(
        self,
        store_id: str,
        signal_type: str,
        signal_value: str,
    ) -> int | None: ...

    async def find_user_by_session(self, store_id: str, session_id: str) -> int | None: ...

    async def create_user(self, store_id: str) -> int: ...

    async def upsert_session(
        self,
        store_id: str,
        session_id: str,
        user_id: int,
        first_seen,
        last_seen,
    ) -> None: ...

    async def upsert_signal(self, signal: IdentitySignal, user_id: int) -> None: ...

    async def merge_users(self, loser_id: int, winner_id: int) -> None: ...
