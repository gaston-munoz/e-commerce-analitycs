from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Sequence

from event_consumer.application.ports.event_repository import EventRepository
from shared.application.ports.event_consumer import BatchOutcome, IncomingMessage
from shared.domain.errors import InvalidEvent, RepositoryError
from shared.domain.event import RawEvent
from shared.domain.value_objects import EventType


@dataclass(frozen=True, slots=True)
class _Parsed:
    message_id: str
    event: RawEvent


class PersistBatch:
    """Pure orchestration over the EventRepository port.

    - Poison pills (un-parseable bodies) → rejected (DLQ)
    - Repository failure                  → none acked, none rejected → requeue all
    - Otherwise                           → all parsed events acked
    """

    def __init__(self, repo: EventRepository, log: logging.Logger) -> None:
        self._repo = repo
        self._log = log

    async def __call__(self, messages: Sequence[IncomingMessage]) -> BatchOutcome:
        parsed: list[_Parsed] = []
        rejected: list[str] = []
        for msg in messages:
            try:
                parsed.append(_Parsed(message_id=msg.message_id, event=_decode(msg.payload)))
            except InvalidEvent as exc:
                self._log.warning(
                    "poison_pill",
                    extra={"message_id": msg.message_id, "field": exc.field, "reason": exc.reason},
                )
                rejected.append(msg.message_id)

        if not parsed:
            return BatchOutcome(acked=[], rejected=rejected)

        try:
            result = await self._repo.insert_batch([p.event for p in parsed])
        except RepositoryError as exc:
            self._log.error(
                "persist_batch_failed",
                extra={"reason": str(exc), "size": len(parsed)},
            )
            return BatchOutcome(acked=[], rejected=rejected)  # transient → requeue parsed ones

        self._log.info(
            "persist_batch_ok",
            extra={
                "requested": result.requested,
                "inserted": result.inserted,
                "duplicates": result.requested - result.inserted,
                "rejected": len(rejected),
            },
        )
        return BatchOutcome(acked=[p.message_id for p in parsed], rejected=rejected)


def _decode(payload: bytes) -> RawEvent:
    try:
        body = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidEvent("payload", "not valid JSON") from exc
    try:
        return RawEvent(
            store_id=str(body["store_id"]),
            event_type=EventType.from_string(body["event_type"]),
            session_id=str(body["session_id"]),
            occurred_at=datetime.fromisoformat(body["occurred_at"]),
            user_ip=str(body["user_ip"]),
            event_object_id=str(body["event_object_id"]),
        )
    except (KeyError, ValueError, TypeError) as exc:
        raise InvalidEvent("payload", f"unexpected shape: {exc}") from exc
