from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from dateutil import parser as date_parser

from shared.domain.errors import InvalidEvent
from shared.domain.event import RawEvent
from shared.domain.value_objects import EventType

REQUIRED_FIELDS: tuple[str, ...] = (
    "store_id",
    "event_type",
    "session_id",
    "timestamp",
    "user_ip",
    "event_object_id",
)


class ValidationStep(Protocol):
    def validate(self, payload: dict[str, Any]) -> None: ...


@dataclass(frozen=True, slots=True)
class RequiredFields:
    def validate(self, payload: dict[str, Any]) -> None:
        for field in REQUIRED_FIELDS:
            value = payload.get(field)
            if value is None or (isinstance(value, str) and not value.strip()):
                raise InvalidEvent(field, "missing or empty")


@dataclass(frozen=True, slots=True)
class EventTypeMembership:
    def validate(self, payload: dict[str, Any]) -> None:
        try:
            EventType.from_string(payload["event_type"])
        except ValueError as exc:
            raise InvalidEvent("event_type", str(exc)) from exc


@dataclass(frozen=True, slots=True)
class ISO8601Timestamp:
    def validate(self, payload: dict[str, Any]) -> None:
        try:
            payload["_parsed_timestamp"] = date_parser.isoparse(payload["timestamp"])
        except (TypeError, ValueError) as exc:
            raise InvalidEvent("timestamp", "not a valid ISO 8601 datetime") from exc


@dataclass(frozen=True, slots=True)
class IPAddressFormat:
    def validate(self, payload: dict[str, Any]) -> None:
        try:
            ipaddress.ip_address(payload["user_ip"])
        except ValueError as exc:
            raise InvalidEvent("user_ip", "not a valid IP address") from exc


def default_validation_chain() -> tuple[ValidationStep, ...]:
    return (
        RequiredFields(),
        EventTypeMembership(),
        ISO8601Timestamp(),
        IPAddressFormat(),
    )


class EventBuilder:

    def __init__(self, steps: tuple[ValidationStep, ...] | None = None) -> None:
        self._steps = steps or default_validation_chain()

    def build(self, payload: dict[str, Any]) -> RawEvent:
        scratch: dict[str, Any] = dict(payload)
        for step in self._steps:
            step.validate(scratch)
        return RawEvent(
            store_id=scratch["store_id"],
            event_type=EventType.from_string(scratch["event_type"]),
            session_id=scratch["session_id"],
            occurred_at=_as_aware(scratch["_parsed_timestamp"]),
            user_ip=scratch["user_ip"],
            event_object_id=scratch["event_object_id"],
        )


def _as_aware(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        from datetime import timezone

        return dt.replace(tzinfo=timezone.utc)
    return dt
