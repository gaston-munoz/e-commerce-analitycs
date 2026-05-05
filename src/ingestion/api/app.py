from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI

from ingestion.api.routes import router
from ingestion.application.use_cases.ingest_batch import IngestBatch
from ingestion.application.use_cases.ingest_event import IngestEvent
from ingestion.domain.validators import EventBuilder
from shared.config.settings import Settings
from shared.infrastructure.logging.json_logger import configure_logging
from shared.infrastructure.messaging.factory import build_broker_factory


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    log = configure_logging(component="ingestion-api", level=settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await _startup(app, settings, log)
        try:
            yield
        finally:
            await _shutdown(app, log)

    app = FastAPI(title="Ingestion API", lifespan=lifespan, Reloa=True)
    app.include_router(router)
    return app


async def _startup(app: FastAPI, settings: Settings, log: logging.Logger) -> None:
    factory = await build_broker_factory(settings)
    await factory.setup_topology()
    publisher = await factory.publisher()
    builder = EventBuilder()

    app.state.broker_factory = factory
    app.state.publisher = publisher
    app.state.ingest_event = IngestEvent(publisher=publisher, builder=builder, log=log)
    app.state.ingest_batch = IngestBatch(publisher=publisher, builder=builder, log=log, max_batch_size=settings.max_batch_size)
    log.info("ingestion_api_started", extra={"broker": settings.broker})


async def _shutdown(app: FastAPI, log: logging.Logger) -> None:
    publisher = getattr(app.state, "publisher", None)
    factory = getattr(app.state, "broker_factory", None)
    if publisher is not None:
        await publisher.close()
    if factory is not None:
        await factory.close()
    log.info("ingestion_api_stopped")
