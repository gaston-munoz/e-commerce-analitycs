from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI

from reporting.api.routes import router
from reporting.adapters.repositories.postgres_journey_query import PostgresJourneyQuery
from reporting.adapters.repositories.postgres_stats_query import PostgresStatsQuery
from reporting.application.use_cases.get_funnel_report import GetFunnelReport
from reporting.application.use_cases.get_journey import GetJourney
from shared.config.settings import Settings
from shared.infrastructure.logging.json_logger import configure_logging
from shared.infrastructure.persistence.pool import create_pool


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    log = configure_logging(component="reporting-api", level=settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await _startup(app, settings, log)
        try:
            yield
        finally:
            await _shutdown(app, log)

    app = FastAPI(title="Reporting API", lifespan=lifespan)
    app.include_router(router)
    return app


async def _startup(app: FastAPI, settings: Settings, log: logging.Logger) -> None:
    pool = await create_pool(
        settings.postgres_dsn,
        min_size=settings.postgres_pool_min,
        max_size=settings.postgres_pool_max,
    )
    app.state.pool = pool
    app.state.get_funnel = GetFunnelReport(query=PostgresStatsQuery(pool))
    app.state.get_journey = GetJourney(query=PostgresJourneyQuery(pool))
    log.info("reporting_api_started")


async def _shutdown(app: FastAPI, log: logging.Logger) -> None:
    pool = getattr(app.state, "pool", None)
    if pool is not None:
        await pool.close()
    log.info("reporting_api_stopped")
