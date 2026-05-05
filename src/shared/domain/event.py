from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime

from shared.domain.value_objects import EventType

_EVENT_NAMESPACE = uuid.UUID("8a3a8c6e-2f1f-4c1d-9c4f-7d4a3a1c2b5e")


@dataclass(frozen=True, slots=True)
class RawEvent:
    store_id: str
    event_type: EventType
    session_id: str
    occurred_at: datetime
    user_ip: str
    event_object_id: str
    event_uuid: uuid.UUID = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_uuid", self._derive_uuid())

    def _derive_uuid(self) -> uuid.UUID:
        key = "|".join(
            [
                self.store_id,
                self.event_type.value,
                self.session_id,
                self.occurred_at.isoformat(timespec="milliseconds"),
                self.event_object_id,
            ]
        )
        return uuid.uuid5(_EVENT_NAMESPACE, key)
