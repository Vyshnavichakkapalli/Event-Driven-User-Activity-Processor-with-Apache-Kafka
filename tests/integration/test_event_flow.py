import json
import os
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import pytest
import requests
from kafka import KafkaConsumer, KafkaProducer

KAFKA_BOOTSTRAP = os.getenv("TEST_KAFKA_BOOTSTRAP", "localhost:9092")
DB_DSN = os.getenv(
    "TEST_DB_DSN",
    "dbname=user_metrics_db user=user password=password host=localhost port=5432",
)
RAW_TOPIC = os.getenv("TEST_RAW_TOPIC", "raw_user_activities")
PROCESSED_TOPIC = os.getenv("TEST_PROCESSED_TOPIC", "processed_user_metrics")
DLQ_TOPIC = os.getenv("TEST_DLQ_TOPIC", "dlq_user_activities")
HEALTH_URL = os.getenv("TEST_HEALTH_URL", "http://localhost:8000/health")


@pytest.fixture(scope="module")
def ensure_stack_is_up():
    deadline = time.time() + 90
    while time.time() < deadline:
        try:
            r = requests.get(HEALTH_URL, timeout=2)
            if r.status_code == 200:
                return
        except Exception:
            pass
        time.sleep(2)

    pytest.skip("Integration stack is not up. Run docker compose up -d --build first.")


@pytest.fixture
def kafka_producer(ensure_stack_is_up):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    yield producer
    producer.flush(timeout=10)
    producer.close(timeout=10)


@pytest.fixture
def processed_consumer(ensure_stack_is_up):
    consumer = KafkaConsumer(
        PROCESSED_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="latest",
        group_id=f"test-processed-{uuid.uuid4()}",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    yield consumer
    consumer.close()


@pytest.fixture
def dlq_consumer(ensure_stack_is_up):
    consumer = KafkaConsumer(
        DLQ_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="latest",
        group_id=f"test-dlq-{uuid.uuid4()}",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    yield consumer
    consumer.close()


def _fetch_event_count(report_date: str, event_type: str) -> int:
    with psycopg2.connect(DB_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT event_count FROM daily_event_type_counts
                WHERE report_date = %s AND event_type = %s
                """,
                (report_date, event_type),
            )
            row = cur.fetchone()
            return row[0] if row else 0


def _fetch_unique_users(report_date: str) -> int:
    with psycopg2.connect(DB_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT unique_users_count FROM daily_unique_users WHERE report_date = %s",
                (report_date,),
            )
            row = cur.fetchone()
            return row[0] if row else 0


def _poll_for_metric(consumer: KafkaConsumer, predicate, timeout_sec: int = 25):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        records = consumer.poll(timeout_ms=1000)
        for _, batch in records.items():
            for message in batch:
                if predicate(message.value):
                    return message.value
    return None


def test_valid_event_flow_and_idempotency(kafka_producer, processed_consumer):
    event_id = f"evt-{uuid.uuid4()}"
    report_date = datetime.now(timezone.utc).date().isoformat()

    event = {
        "event_id": event_id,
        "user_id": f"user-{uuid.uuid4()}",
        "event_type": "click",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "details": {"button": "checkout"},
    }

    kafka_producer.send(RAW_TOPIC, value=event).get(timeout=10)

    metric = _poll_for_metric(
        processed_consumer,
        lambda m: m.get("date") == report_date and m.get("metric_type") == "daily_event_type_count",
    )
    assert metric is not None

    count_after_first = _fetch_event_count(report_date, "click")
    users_after_first = _fetch_unique_users(report_date)
    assert count_after_first >= 1
    assert users_after_first >= 1

    kafka_producer.send(RAW_TOPIC, value=event).get(timeout=10)
    time.sleep(3)

    count_after_duplicate = _fetch_event_count(report_date, "click")
    users_after_duplicate = _fetch_unique_users(report_date)

    assert count_after_duplicate == count_after_first
    assert users_after_duplicate == users_after_first


def test_malformed_message_goes_to_dlq(ensure_stack_is_up, dlq_consumer):
    raw_producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        raw_producer.send(RAW_TOPIC, value=b"{this-is-not-json").get(timeout=10)
    finally:
        raw_producer.flush(timeout=10)
        raw_producer.close(timeout=10)

    dlq_message = _poll_for_metric(
        dlq_consumer,
        lambda m: isinstance(m, dict) and "json_deserialization_error" in m.get("error", ""),
    )
    assert dlq_message is not None
