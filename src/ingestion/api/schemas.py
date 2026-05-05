from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, RootModel


class EventInput(BaseModel):
    """HTTP-boundary DTO. Domain validation happens deeper — this only enforces
    JSON shape so we can return structured 400s for typing errors."""

    store_id: str
    event_type: str
    session_id: str
    timestamp: str
    user_ip: str
    event_object_id: str

    def to_payload(self) -> dict[str, Any]:
        return self.model_dump()


class EventBatchInput(RootModel[list[EventInput]]):
    pass


class IngestAccepted(BaseModel):
    event_uuid: str


class BatchAccepted(BaseModel):
    accepted_count: int = Field(description="Events forwarded to the broker.")
    rejected_count: int = Field(description="Events that failed validation.")
    accepted: list[str]
    errors: list[dict[str, Any]]


class HealthResponse(BaseModel):
    status: str
    component: str
