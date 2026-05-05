from __future__ import annotations

import logging
from typing import Any

from ingestion.domain.validators import EventBuilder
from shared.application.ports.event_publisher import EventPublisher


class IngestEvent:
    def __init__(
        self,
        publisher: EventPublisher,
        builder: EventBuilder,
        log: logging.Logger,
    ) -> None:
        self._publisher = publisher
        self._builder = builder
        self._log = log

    async def __call__(self, payload: dict[str, Any]) -> str:
        event = self._builder.build(payload)
        await self._publisher.publish(event)
        self._log.info(
            "event_ingested",
            extra={
                "event_uuid": str(event.event_uuid),
                "store_id": event.store_id,
                "event_type": event.event_type.value,
            },
        )
        return str(event.event_uuid)
