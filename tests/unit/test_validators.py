from __future__ import annotations

import pytest

from ingestion.domain.validators import EventBuilder
from shared.domain.errors import InvalidEvent


def _payload(**overrides) -> dict:
    base = {
        "store_id": "store_1",
        "event_type": "page_view",
        "session_id": "sess_1",
        "timestamp": "2024-01-15T10:23:45.123Z",
        "user_ip": "192.168.1.1",
        "event_object_id": "/products",
    }
    base.update(overrides)
    return base


def test_builds_a_valid_event() -> None:
    builder = EventBuilder()
    event = builder.build(_payload())
    assert event.store_id == "store_1"
    assert event.event_object_id == "/products"


def test_missing_field_rejected() -> None:
    builder = EventBuilder()
    payload = _payload()
    payload.pop("session_id")
    with pytest.raises(InvalidEvent) as exc:
        builder.build(payload)
    assert exc.value.field == "session_id"


def test_unknown_event_type_rejected() -> None:
    builder = EventBuilder()
    with pytest.raises(InvalidEvent) as exc:
        builder.build(_payload(event_type="page_lick"))
    assert exc.value.field == "event_type"


def test_bad_timestamp_rejected() -> None:
    builder = EventBuilder()
    with pytest.raises(InvalidEvent) as exc:
        builder.build(_payload(timestamp="not-a-date"))
    assert exc.value.field == "timestamp"


def test_bad_ip_rejected() -> None:
    builder = EventBuilder()
    with pytest.raises(InvalidEvent) as exc:
        builder.build(_payload(user_ip="not-an-ip"))
    assert exc.value.field == "user_ip"


def test_event_uuid_is_deterministic() -> None:
    builder = EventBuilder()
    e1 = builder.build(_payload())
    e2 = builder.build(_payload())
    assert e1.event_uuid == e2.event_uuid
