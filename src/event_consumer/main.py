from __future__ import annotations

import asyncio
import signal

from event_consumer.adapters.outbound.postgres_event_repository import PostgresEventRepository
from event_consumer.application.use_cases.persist_batch import PersistBatch
from shared.config.settings import Settings
from shared.infrastructure.logging.json_logger import configure_logging
from shared.infrastructure.messaging.factory import build_broker_factory
from shared.infrastructure.persistence.pool import create_pool


async def run() -> None:
    settings = Settings()
    log = configure_logging(component="event-consumer", level=settings.log_level)

    pool = await create_pool(
        settings.postgres_dsn,
        min_size=settings.postgres_pool_min,
        max_size=settings.postgres_pool_max,
    )
    factory = await build_broker_factory(settings)
    await factory.setup_topology()
    consumer = await factory.consumer()

    repo = PostgresEventRepository(pool)
    handler = PersistBatch(repo=repo, log=log)

    stop_event = asyncio.Event()

    def _request_stop() -> None:
        log.info("shutdown_signal_received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _request_stop)

    log.info("event_consumer_started", extra={"broker": settings.broker})
    runner = asyncio.create_task(
        consumer.run(
            handler=handler,
            batch_size=settings.consumer_batch_size,
            max_wait_ms=settings.consumer_max_wait_ms,
        )
    )
    try:
        await stop_event.wait()
    finally:
        await consumer.stop()
        runner.cancel()
        try:
            await runner
        except asyncio.CancelledError:
            pass
        await consumer.close()
        await factory.close()
        await pool.close()
        log.info("event_consumer_stopped")


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
