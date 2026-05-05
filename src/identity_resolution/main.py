from __future__ import annotations

import asyncio
import signal

from identity_resolution.adapters.outbound.postgres_event_reader import (
    PostgresUnprocessedEventsReader,
)
from identity_resolution.adapters.outbound.postgres_identity_repository import (
    transactional_repo_factory,
)
from identity_resolution.application.use_cases.resolve_identities import ResolveIdentities
from shared.config.settings import Settings
from shared.infrastructure.logging.json_logger import configure_logging
from shared.infrastructure.persistence.pool import create_pool


async def run() -> None:
    settings = Settings()
    log = configure_logging(component="identity-worker", level=settings.log_level)
    pool = await create_pool(
        settings.postgres_dsn,
        min_size=settings.postgres_pool_min,
        max_size=settings.postgres_pool_max,
    )
    reader = PostgresUnprocessedEventsReader(pool)
    repo_factory = transactional_repo_factory(pool)
    use_case = ResolveIdentities(reader=reader, repo_factory=repo_factory, log=log)

    stop_event = asyncio.Event()

    def _request_stop() -> None:
        log.info("shutdown_signal_received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _request_stop)

    log.info("identity_worker_started")
    try:
        while not stop_event.is_set():
            try:
                processed = await use_case(batch_size=settings.identity_batch_size)
            except Exception as exc:
                log.exception("identity_pass_failed", extra={"error": str(exc)})
                processed = 0
            # Idle backoff when there's nothing to do, otherwise loop tight.
            wait = (
                0.1 if processed == settings.identity_batch_size else settings.identity_tick_seconds
            )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=wait)
            except asyncio.TimeoutError:
                continue
    finally:
        await pool.close()
        log.info("identity_worker_stopped")


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
