from __future__ import annotations

from datetime import date

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, status
from pydantic import BaseModel

from reporting.application.use_cases.get_funnel_report import (
    GetFunnelReport,
    InvalidDateRange,
)
from reporting.application.use_cases.get_journey import GetJourney

router = APIRouter()


def get_funnel(request: Request) -> GetFunnelReport:
    return request.app.state.get_funnel


def get_journey(request: Request) -> GetJourney:
    return request.app.state.get_journey


class HealthResponse(BaseModel):
    status: str
    component: str


@router.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="ok", component="reporting-api")


@router.get("/stores/{store_id}/report")
async def funnel_report(
    store_id: str = Path(..., min_length=1),
    date_from: date = Query(..., alias="from"),
    date_to: date = Query(..., alias="to"),
    use_case: GetFunnelReport = Depends(get_funnel),
) -> dict:
    try:
        rows = await use_case(store_id=store_id, date_from=date_from, date_to=date_to)
    except InvalidDateRange as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    return {
        "store_id": store_id,
        "from": date_from.isoformat(),
        "to": date_to.isoformat(),
        "days": [
            {
                "date": row.day.isoformat(),
                "unique_users": row.unique_users,
                "sessions": row.sessions,
                "page_views": row.page_views,
                "add_to_carts": row.add_to_carts,
                "checkouts_started": row.checkouts_started,
                "checkouts_completed": row.checkouts_completed,
            }
            for row in rows
        ],
    }


@router.get("/conversions/{checkout_id}/journey")
async def conversion_journey(
    checkout_id: str = Path(..., min_length=1),
    use_case: GetJourney = Depends(get_journey),
) -> dict:
    journey = await use_case(checkout_id=checkout_id)
    if journey is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="checkout_id not found")
    return {
        "checkout_id": journey.checkout_id,
        "store_id": journey.store_id,
        "conversion_date": journey.conversion_date.isoformat(),
        "sessions": [
            {
                "session_id": s.session_id,
                "first_seen": s.first_seen.isoformat(),
                "last_seen": s.last_seen.isoformat(),
                "events": [{"type": e.event_type, "object_id": e.object_id} for e in s.events],
            }
            for s in journey.sessions
        ],
    }
