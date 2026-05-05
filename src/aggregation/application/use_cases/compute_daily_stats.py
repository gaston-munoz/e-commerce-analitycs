from __future__ import annotations

import logging

from aggregation.application.ports.stats_repository import StatsRepository


class ComputeDailyStats:
    """Periodic recomputation strategy:

    Find every (date) bucket touched by an event in the recent window, then
    recompute that day's row in `daily_store_stats`. Idempotent — same input
    produces the same output, regardless of how many times it runs.
    """

    def __init__(self, repo: StatsRepository, log: logging.Logger) -> None:
        self._repo = repo
        self._log = log

    async def __call__(self, since_seconds: int) -> int:
        days = await self._repo.days_with_recent_events(since_seconds=since_seconds)
        if not days:
            return 0
        affected = await self._repo.recompute_days(days)
        self._log.info("aggregation_pass_done", extra={"days": len(days), "rows_written": affected})
        return affected
