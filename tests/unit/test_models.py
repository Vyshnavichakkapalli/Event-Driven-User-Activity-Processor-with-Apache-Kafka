import pytest

from src.models import UserActivityEvent


def test_user_activity_event_valid_payload():
    payload = {
        "event_id": "uuid-1",
        "user_id": "user-1",
        "event_type": "page_view",
        "timestamp": "2026-07-16T10:15:00Z",
        "details": {"page_url": "/home"},
    }

    event = UserActivityEvent.model_validate(payload)

    assert event.event_id == "uuid-1"
    assert event.user_id == "user-1"
    assert event.event_type == "page_view"


def test_user_activity_event_missing_required_field():
    payload = {
        "event_id": "uuid-2",
        "event_type": "click",
        "timestamp": "2026-07-16T10:15:00Z",
        "details": {},
    }

    with pytest.raises(Exception):
        UserActivityEvent.model_validate(payload)
