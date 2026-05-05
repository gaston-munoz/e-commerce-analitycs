from __future__ import annotations

from dataclasses import asdict

from fastapi import APIRouter, Depends, HTTPException, Request, status

from ingestion.api.schemas import (
    BatchAccepted,
    EventBatchInput,
    EventInput,
    HealthResponse,
    IngestAccepted,
)
from ingestion.application.use_cases.ingest_batch import (
    BatchTooLarge,
    IngestBatch,
)
from ingestion.application.use_cases.ingest_event import IngestEvent
from shared.domain.errors import InvalidEvent

router = APIRouter()


def get_ingest_event(request: Request) -> IngestEvent:
    return request.app.state.ingest_event


def get_ingest_batch(request: Request) -> IngestBatch:
    return request.app.state.ingest_batch


@router.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="ok", component="ingestion-api")


@router.post(
    "/events",
    response_model=IngestAccepted,
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_single(
    body: EventInput,
    use_case: IngestEvent = Depends(get_ingest_event),
) -> IngestAccepted:
    try:
        event_uuid = await use_case(body.to_payload())
    except InvalidEvent as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"field": exc.field, "reason": exc.reason},
        ) from exc
    return IngestAccepted(event_uuid=event_uuid)


@router.post(
    "/events/batch",
    response_model=BatchAccepted,
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_batch(
    body: EventBatchInput,
    use_case: IngestBatch = Depends(get_ingest_batch),
) -> BatchAccepted:
    try:
        result = await use_case([item.to_payload() for item in body.root])
    except BatchTooLarge as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"field": exc.field, "reason": exc.reason},
        ) from exc
    return BatchAccepted(
        accepted_count=len(result.accepted),
        rejected_count=len(result.errors),
        accepted=result.accepted,
        errors=[asdict(e) for e in result.errors],
    )
