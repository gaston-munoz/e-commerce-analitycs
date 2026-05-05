from __future__ import annotations

import asyncio
import signal

from aggregation.adapters.outbound.postgres_stats_repository import PostgresStatsRepository
from aggregation.application.use_cases.compute_daily_stats import ComputeDailyStats
from shared.config.settings import Settings
from shared.infrastructure.logging.json_logger import configure_logging
from shared.infrastructure.persistence.pool import create_pool


async def run() -> None:
    settings = Settings()
    log = configure_logging(component="aggregation-worker", level=settings.log_level)
    pool = await create_pool(
        settings.postgres_dsn,
        min_size=settings.postgres_pool_min,
        max_size=settings.postgres_pool_max,
    )
    repo = PostgresStatsRepository(pool)
    use_case = ComputeDailyStats(repo=repo, log=log)

    stop_event = asyncio.Event()

    def _request_stop() -> None:
        log.info("shutdown_signal_received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _request_stop)

    log.info("aggregation_worker_started")
    # Recompute-window: a few ticks of slack so late events still get folded in.
    since_seconds = settings.aggregation_tick_seconds * 5
    try:
        while not stop_event.is_set():
            try:
                await use_case(since_seconds=since_seconds)
            except Exception as exc:
                log.exception("aggregation_pass_failed", extra={"error": str(exc)})
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=settings.aggregation_tick_seconds)
            except asyncio.TimeoutError:
                continue
    finally:
        await pool.close()
        log.info("aggregation_worker_stopped")


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
