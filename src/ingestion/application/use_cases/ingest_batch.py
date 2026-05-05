from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from ingestion.domain.validators import EventBuilder
from shared.application.ports.event_publisher import EventPublisher
from shared.domain.errors import InvalidEvent
from shared.domain.event import RawEvent


@dataclass(frozen=True, slots=True)
class BatchItemError:
    index: int
    field: str
    reason: str


@dataclass(frozen=True, slots=True)
class BatchIngestResult:
    accepted: list[str]
    errors: list[BatchItemError]


class BatchTooLarge(InvalidEvent):
    def __init__(self, size: int, max_size: int) -> None:
        super().__init__("batch", f"batch of {size} exceeds max of {max_size}")


class IngestBatch:
    def __init__(
        self,
        publisher: EventPublisher,
        builder: EventBuilder,
        log: logging.Logger,
        max_batch_size: int,
    ) -> None:
        self._publisher = publisher
        self._builder = builder
        self._log = log
        self._max_batch_size = max_batch_size

    async def __call__(self, payloads: list[dict[str, Any]]) -> BatchIngestResult:
        if len(payloads) > self._max_batch_size:
            raise BatchTooLarge(len(payloads), self._max_batch_size)

        valid: list[RawEvent] = []
        errors: list[BatchItemError] = []
        for index, payload in enumerate(payloads):
            try:
                valid.append(self._builder.build(payload))
            except InvalidEvent as exc:
                errors.append(BatchItemError(index=index, field=exc.field, reason=exc.reason))

        if valid:
            await self._publisher.publish_batch(valid)

        self._log.info(
            "batch_ingested",
            extra={"accepted": len(valid), "rejected": len(errors)},
        )
        return BatchIngestResult(
            accepted=[str(e.event_uuid) for e in valid],
            errors=errors,
        )
