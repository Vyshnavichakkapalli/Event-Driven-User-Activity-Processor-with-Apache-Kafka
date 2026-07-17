from __future__ import annotations

import json
import logging
from typing import Any

from kafka import KafkaProducer

logger = logging.getLogger(__name__)


class BaseJsonProducer:
    def __init__(self, kafka_broker: str):
        self._producer = KafkaProducer(
            bootstrap_servers=kafka_broker,
            value_serializer=lambda v: json.dumps(v, default=self._json_default).encode("utf-8"),
            key_serializer=lambda v: v.encode("utf-8") if v else None,
            retries=5,
            acks="all",
            linger_ms=5,
        )

    @staticmethod
    def _json_default(value: Any) -> Any:
        if isinstance(value, bytes):
            return value.decode("utf-8", errors="replace")
        raise TypeError(f"Object of type {value.__class__.__name__} is not JSON serializable")

    def health_check(self) -> bool:
        try:
            _ = self._producer.bootstrap_connected()
            self._producer.partitions_for("__consumer_offsets")
            return True
        except Exception:
            return False

    def close(self) -> None:
        self._producer.flush(timeout=10)
        self._producer.close(timeout=10)


class MetricsProducer(BaseJsonProducer):
    def __init__(self, kafka_broker: str, topic: str):
        super().__init__(kafka_broker)
        self._topic = topic

    def publish_metrics(self, metrics_data: dict[str, Any]) -> None:
        future = self._producer.send(
            self._topic,
            key=f"{metrics_data.get('date', 'unknown')}",
            value=metrics_data,
        )
        record_metadata = future.get(timeout=10)
        logger.info(
            "Published metrics event to topic=%s partition=%s offset=%s",
            record_metadata.topic,
            record_metadata.partition,
            record_metadata.offset,
        )


class DLQProducer(BaseJsonProducer):
    def __init__(self, kafka_broker: str, topic: str):
        super().__init__(kafka_broker)
        self._topic = topic

    def publish_dlq(self, payload: dict[str, Any]) -> None:
        future = self._producer.send(self._topic, value=payload)
        _ = future.get(timeout=10)
