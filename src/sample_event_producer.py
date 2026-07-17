from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_TOPIC = os.getenv("RAW_EVENTS_TOPIC", "raw_user_activities")


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    event = {
        "event_id": f"sample-{uuid.uuid4()}",
        "user_id": "user_001",
        "event_type": "page_view",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "details": {"page_url": "/products/xyz", "referrer": "/home"},
    }

    try:
        producer.send(RAW_TOPIC, value=event).get(timeout=10)
        print("Published sample event:", event)
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
