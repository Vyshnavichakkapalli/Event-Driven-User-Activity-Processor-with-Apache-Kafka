from datetime import date

import pytest

from src.db_manager import AggregateUpdateResult
from src.processor import EventProcessor


class FakeDBManager:
    def __init__(self, result: AggregateUpdateResult):
        self.result = result
        self.calls = []

    def process_event_aggregate(self, event_id, user_id, event_type, report_date: date):
        self.calls.append(
            {
                "event_id": event_id,
                "user_id": user_id,
                "event_type": event_type,
                "report_date": report_date,
            }
        )
        return self.result


class FakeMetricsProducer:
    def __init__(self):
        self.messages = []

    def publish_metrics(self, metrics_data):
        self.messages.append(metrics_data)


def test_process_event_publishes_metrics_on_new_event():
    db = FakeDBManager(
        AggregateUpdateResult(
            was_processed=True,
            unique_users_count=7,
            event_type_count=12,
            top_5_event_types=[{"event_type": "page_view", "event_count": 12}],
        )
    )
    producer = FakeMetricsProducer()
    processor = EventProcessor(db, producer)

    event = {
        "event_id": "evt-1",
        "user_id": "user-1",
        "event_type": "page_view",
        "timestamp": "2026-07-16T00:00:00Z",
        "details": {},
    }

    processed = processor.process_event(event)

    assert processed is True
    assert len(db.calls) == 1
    assert len(producer.messages) == 3
    assert producer.messages[0]["metric_type"] == "daily_unique_users"
    assert producer.messages[1]["metric_type"] == "daily_event_type_count"
    assert producer.messages[2]["metric_type"] == "top_5_event_types"


def test_process_event_duplicate_is_idempotent():
    db = FakeDBManager(
        AggregateUpdateResult(
            was_processed=False,
            unique_users_count=None,
            event_type_count=None,
            top_5_event_types=[],
        )
    )
    producer = FakeMetricsProducer()
    processor = EventProcessor(db, producer)

    event = {
        "event_id": "evt-dup",
        "user_id": "user-1",
        "event_type": "click",
        "timestamp": "2026-07-16T00:00:00Z",
        "details": {},
    }

    processed = processor.process_event(event)

    assert processed is False
    assert len(producer.messages) == 0


def test_process_event_invalid_schema_raises_value_error():
    db = FakeDBManager(
        AggregateUpdateResult(
            was_processed=False,
            unique_users_count=None,
            event_type_count=None,
            top_5_event_types=[],
        )
    )
    producer = FakeMetricsProducer()
    processor = EventProcessor(db, producer)

    with pytest.raises(ValueError):
        processor.process_event(
            {
                "event_id": "evt-bad",
                "event_type": "click",
                "timestamp": "2026-07-16T00:00:00Z",
            }
        )
