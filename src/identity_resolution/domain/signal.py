from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Iterator

from shared.domain.value_objects import CHECKOUT_EVENTS, EventType, SignalType


@dataclass(frozen=True, slots=True)
class IdentitySignal:
    store_id: str
    signal_type: SignalType
    signal_value: str
    session_id: str
    occurred_at: datetime


@dataclass(frozen=True, slots=True)
class EventSnapshot:
    """Minimal projection the identity worker needs from a raw event."""

    id: int
    store_id: str
    event_type: EventType
    session_id: str
    occurred_at: datetime
    user_ip: str
    event_object_id: str

    def signals(self) -> Iterator[IdentitySignal]:
        yield IdentitySignal(
            store_id=self.store_id,
            signal_type=SignalType.IP,
            signal_value=self.user_ip,
            session_id=self.session_id,
            occurred_at=self.occurred_at,
        )
        if self.event_type in CHECKOUT_EVENTS:
            yield IdentitySignal(
                store_id=self.store_id,
                signal_type=SignalType.CHECKOUT_ID,
                signal_value=self.event_object_id,
                session_id=self.session_id,
                occurred_at=self.occurred_at,
            )
