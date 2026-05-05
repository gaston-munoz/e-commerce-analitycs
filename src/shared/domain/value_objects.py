from __future__ import annotations

from enum import Enum


class EventType(str, Enum):
    PAGE_VIEW = "page_view"
    ADD_TO_CART = "add_to_cart"
    CHECKOUT_START = "checkout_start"
    CHECKOUT_SUCCESS = "checkout_success"

    @classmethod
    def from_string(cls, raw: str) -> "EventType":
        try:
            return cls(raw)
        except ValueError as exc:
            raise ValueError(f"unknown event_type: {raw!r}") from exc


class SignalType(str, Enum):
    IP = "ip"
    CHECKOUT_ID = "checkout_id"


CHECKOUT_EVENTS: frozenset[EventType] = frozenset(
    {EventType.CHECKOUT_START, EventType.CHECKOUT_SUCCESS}
)
