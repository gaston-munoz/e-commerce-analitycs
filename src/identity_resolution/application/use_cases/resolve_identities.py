from __future__ import annotations

import logging
from collections import defaultdict
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Callable

from identity_resolution.application.ports.identity_repository import IdentityRepository
from identity_resolution.application.ports.unprocessed_events_reader import (
    UnprocessedEventsReader,
)
from identity_resolution.domain.identity_graph import IdentityGraph
from identity_resolution.domain.signal import EventSnapshot, IdentitySignal

# Factory: a fresh transactional repo per pass keeps the use case unaware of asyncpg.
RepoFactory = Callable[[], AbstractAsyncContextManager[IdentityRepository]]


@dataclass(frozen=True, slots=True)
class _SessionWindow:
    user_id: int
    first_seen: datetime
    last_seen: datetime


class ResolveIdentities:
    """One pass:
    1. Fetch unprocessed events.
    2. Resolve every signal → (existing user | new user). Track merges in a DSU.
    3. Persist signals, sessions, merges in one transaction.
    4. Mark events processed.
    """

    def __init__(
        self,
        reader: UnprocessedEventsReader,
        repo_factory: RepoFactory,
        log: logging.Logger,
    ) -> None:
        self._reader = reader
        self._repo_factory = repo_factory
        self._log = log

    async def __call__(self, batch_size: int) -> int:
        events = await self._reader.fetch(batch_size)
        if not events:
            return 0

        async with self._repo_factory() as repo:
            graph = IdentityGraph()
            session_user: dict[tuple[str, str], int] = {}
            signal_user: dict[tuple[str, str, str], int] = {}
            session_window: dict[tuple[str, str], _SessionWindow] = {}
            pending_signals: list[tuple[IdentitySignal, int]] = []

            for event in events:
                user_id = await self._resolve_event(
                    event, repo, graph, session_user, signal_user, pending_signals
                )
                self._track_session_window(event, user_id, session_window)

            await self._flush(repo, graph, session_user, session_window, pending_signals)
            await self._reader.mark_processed([e.id for e in events])

        self._log.info(
            "identity_pass_done",
            extra={"events": len(events), "merges": len(graph.merges())},
        )
        return len(events)

    async def _resolve_event(
        self,
        event: EventSnapshot,
        repo: IdentityRepository,
        graph: IdentityGraph,
        session_user: dict[tuple[str, str], int],
        signal_user: dict[tuple[str, str, str], int],
        pending_signals: list[tuple[IdentitySignal, int]],
    ) -> int:
        session_key = (event.store_id, event.session_id)
        candidates: set[int] = set()
        if session_key in session_user:
            candidates.add(session_user[session_key])
        else:
            existing = await repo.find_user_by_session(event.store_id, event.session_id)
            if existing is not None:
                candidates.add(existing)

        signals = list(event.signals())
        for signal in signals:
            sig_key = (signal.store_id, signal.signal_type.value, signal.signal_value)
            # Check the in-memory map first — earlier events in this batch may have
            # registered the same signal but haven't been flushed yet.
            if sig_key in signal_user:
                candidates.add(signal_user[sig_key])
                continue
            user = await repo.find_user_by_signal(*sig_key)
            if user is not None:
                candidates.add(user)
                signal_user[sig_key] = user

        if not candidates:
            user_id = await repo.create_user(event.store_id)
            graph.add(user_id)
        else:
            it = iter(candidates)
            user_id = next(it)
            graph.add(user_id)
            for other in it:
                user_id = graph.union(user_id, other)

        session_user[session_key] = user_id
        for signal in signals:
            sig_key = (signal.store_id, signal.signal_type.value, signal.signal_value)
            signal_user[sig_key] = user_id
            pending_signals.append((signal, user_id))
        return user_id

    def _track_session_window(
        self,
        event: EventSnapshot,
        user_id: int,
        session_window: dict[tuple[str, str], _SessionWindow],
    ) -> None:
        key = (event.store_id, event.session_id)
        existing = session_window.get(key)
        if existing is None:
            session_window[key] = _SessionWindow(user_id, event.occurred_at, event.occurred_at)
            return
        session_window[key] = _SessionWindow(
            user_id=user_id,  # union-find may have updated it
            first_seen=min(existing.first_seen, event.occurred_at),
            last_seen=max(existing.last_seen, event.occurred_at),
        )

    async def _flush(
        self,
        repo: IdentityRepository,
        graph: IdentityGraph,
        session_user: dict[tuple[str, str], int],
        session_window: dict[tuple[str, str], _SessionWindow],
        pending_signals: list[tuple[IdentitySignal, int]],
    ) -> None:
        # Apply merges first so all foreign references end up on the surviving user_id.
        for loser, winner in graph.merges():
            await repo.merge_users(loser_id=loser, winner_id=winner)

        # Resolve every staged user_id through the graph in case it was a loser.
        def resolve(uid: int) -> int:
            return graph.representative(uid)

        # Coalesce sessions that may now point to the same canonical user.
        coalesced: dict[tuple[str, str], _SessionWindow] = defaultdict(
            lambda: _SessionWindow(0, datetime.max, datetime.min)
        )
        for key, win in session_window.items():
            final_user = resolve(win.user_id)
            existing = coalesced.get(key)
            if existing is None:
                coalesced[key] = _SessionWindow(final_user, win.first_seen, win.last_seen)
            else:
                coalesced[key] = _SessionWindow(
                    final_user,
                    min(existing.first_seen, win.first_seen),
                    max(existing.last_seen, win.last_seen),
                )

        for (store_id, session_id), win in coalesced.items():
            await repo.upsert_session(
                store_id=store_id,
                session_id=session_id,
                user_id=win.user_id,
                first_seen=win.first_seen,
                last_seen=win.last_seen,
            )

        for signal, user_id in pending_signals:
            await repo.upsert_signal(signal, resolve(user_id))
