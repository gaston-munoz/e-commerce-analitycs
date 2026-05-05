from __future__ import annotations

import json
from typing import Sequence

import aio_pika

from shared.domain.event import RawEvent


def _serialize(event: RawEvent) -> bytes:
    return json.dumps(
        {
            "event_uuid": str(event.event_uuid),
            "store_id": event.store_id,
            "event_type": event.event_type.value,
            "session_id": event.session_id,
            "occurred_at": event.occurred_at.isoformat(),
            "user_ip": event.user_ip,
            "event_object_id": event.event_object_id,
        }
    ).encode("utf-8")


class RabbitMQPublisher:
    def __init__(
        self,
        channel: aio_pika.abc.AbstractChannel,
        exchange_name: str,
        routing_key: str,
    ) -> None:
        self._channel = channel
        self._exchange_name = exchange_name
        self._routing_key = routing_key

    async def _exchange(self) -> aio_pika.abc.AbstractExchange:
        # Topology is declared by the factory; passive lookup is enough here.
        return await self._channel.get_exchange(self._exchange_name)

    async def publish(self, event: RawEvent) -> None:
        exchange = await self._exchange()
        await exchange.publish(
            aio_pika.Message(
                body=_serialize(event),
                message_id=str(event.event_uuid),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                content_type="application/json",
            ),
            routing_key=self._routing_key,
        )

    async def publish_batch(self, events: Sequence[RawEvent]) -> None:
        exchange = await self._exchange()
        for event in events:
            await exchange.publish(
                aio_pika.Message(
                    body=_serialize(event),
                    message_id=str(event.event_uuid),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    content_type="application/json",
                ),
                routing_key=self._routing_key,
            )

    async def close(self) -> None:
        if not self._channel.is_closed:
            await self._channel.close()
