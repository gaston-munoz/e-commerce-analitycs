from __future__ import annotations

from typing import Optional

import aio_pika

from shared.application.ports.event_consumer import EventConsumer
from shared.application.ports.event_publisher import EventPublisher
from shared.config.settings import Settings
from shared.infrastructure.messaging.rabbitmq.consumer import RabbitMQConsumer
from shared.infrastructure.messaging.rabbitmq.publisher import RabbitMQPublisher


class RabbitMQFactory:

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._connection: Optional[aio_pika.RobustConnection] = None

    async def connect(self) -> None:
        self._connection = await aio_pika.connect_robust(self._settings.rabbitmq_url)

    async def setup_topology(self) -> None:
        assert self._connection is not None, "call connect() first"
        channel = await self._connection.channel()
        try:
            dlx = await channel.declare_exchange(
                self._settings.rabbitmq_dlx,
                aio_pika.ExchangeType.FANOUT,
                durable=True,
            )
            dlq = await channel.declare_queue(self._settings.rabbitmq_dlq, durable=True)
            await dlq.bind(dlx)

            main_exchange = await channel.declare_exchange(
                self._settings.rabbitmq_exchange,
                aio_pika.ExchangeType.DIRECT,
                durable=True,
            )
            main_queue = await channel.declare_queue(
                self._settings.rabbitmq_queue,
                durable=True,
                arguments={"x-dead-letter-exchange": self._settings.rabbitmq_dlx},
            )
            await main_queue.bind(main_exchange, routing_key=self._settings.rabbitmq_queue)
        finally:
            await channel.close()

    async def publisher(self) -> EventPublisher:
        assert self._connection is not None, "call connect() first"
        channel = await self._connection.channel(publisher_confirms=True)
        return RabbitMQPublisher(
            channel=channel,
            exchange_name=self._settings.rabbitmq_exchange,
            routing_key=self._settings.rabbitmq_queue,
        )

    async def consumer(self) -> EventConsumer:
        assert self._connection is not None, "call connect() first"
        channel = await self._connection.channel()
        # Prefetch tuned to allow batch pulls without overflowing one consumer.
        await channel.set_qos(prefetch_count=self._settings.consumer_batch_size * 2)
        return RabbitMQConsumer(channel=channel, queue_name=self._settings.rabbitmq_queue)

    async def close(self) -> None:
        if self._connection is not None:
            await self._connection.close()
            self._connection = None
