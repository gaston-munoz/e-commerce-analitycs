from __future__ import annotations

from typing import Protocol

from shared.application.ports.event_consumer import EventConsumer
from shared.application.ports.event_publisher import EventPublisher
from shared.config.settings import Settings


class BrokerFactory(Protocol):
    """Abstract Factory: a coherent family (publisher + consumer + topology setup)
    per broker implementation. Composition root picks one — application never sees it.
    """

    async def publisher(self) -> EventPublisher: ...

    async def consumer(self) -> EventConsumer: ...

    async def setup_topology(self) -> None: ...

    async def close(self) -> None: ...


async def build_broker_factory(settings: Settings) -> BrokerFactory:
    if settings.broker == "rabbitmq":
        from shared.infrastructure.messaging.rabbitmq.factory import RabbitMQFactory

        factory = RabbitMQFactory(settings)
        await factory.connect()
        return factory
    if settings.broker == "inmemory":
        from shared.infrastructure.messaging.inmemory.factory import InMemoryFactory

        return InMemoryFactory()
    raise ValueError(f"unsupported broker: {settings.broker}")
