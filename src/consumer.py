from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaConsumer

from src.processor import EventProcessor
from src.producer import DLQProducer

logger = logging.getLogger(__name__)


class UserActivityConsumer:
    def __init__(
        self,
        kafka_broker: str,
        topic: str,
        group_id: str,
        processor: EventProcessor,
        dlq_producer: DLQProducer,
    ):
        self._topic = topic
        self._processor = processor
        self._dlq_producer = dlq_producer
        self._running = False
        self._consumer = KafkaConsumer(
            self._topic,
            bootstrap_servers=kafka_broker,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=100,
        )

    def start_consuming(self) -> None:
        self._running = True
        logger.info("Starting consumer topic=%s", self._topic)

        while self._running:
            records_map = self._consumer.poll(timeout_ms=1000)
            for _partition, records in records_map.items():
                for record in records:
                    self._handle_record(record)
                self._consumer.commit()

    def stop(self) -> None:
        self._running = False
        self._consumer.close()

    def _handle_record(self, record: Any) -> None:
        raw_value = record.value
        try:
            event_data = json.loads(raw_value.decode("utf-8"))
        except Exception as exc:
            logger.exception("Malformed JSON received; sending to DLQ")
            self._publish_dlq(raw_value, f"json_deserialization_error: {exc}")
            return

        try:
            self._processor.process_event(event_data)
        except Exception as exc:
            logger.exception("Processing failed; sending event to DLQ")
            self._publish_dlq(event_data, f"processing_error: {exc}")

    def _publish_dlq(self, original_payload: Any, error: str) -> None:
        envelope = {
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "error": error,
            "payload": original_payload,
        }
        try:
            self._dlq_producer.publish_dlq(envelope)
        except Exception:
            logger.exception("Failed to publish DLQ message")
