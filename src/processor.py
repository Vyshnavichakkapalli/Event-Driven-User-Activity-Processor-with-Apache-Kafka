from __future__ import annotations

import logging
from datetime import timezone

from pydantic import ValidationError

from src.db_manager import DBManager
from src.models import ProcessedMetricEvent, UserActivityEvent
from src.producer import MetricsProducer

logger = logging.getLogger(__name__)


class EventProcessor:
    def __init__(self, db_manager: DBManager, metrics_producer: MetricsProducer):
        self._db_manager = db_manager
        self._metrics_producer = metrics_producer

    def process_event(self, event_data: dict) -> bool:
        event = self._parse_event(event_data)
        report_date = event.timestamp.astimezone(timezone.utc).date()

        result = self._db_manager.process_event_aggregate(
            event_id=event.event_id,
            user_id=event.user_id,
            event_type=event.event_type,
            report_date=report_date,
        )

        if not result.was_processed:
            logger.info("Duplicate event ignored event_id=%s", event.event_id)
            return False

        self._metrics_producer.publish_metrics(
            ProcessedMetricEvent(
                date=str(report_date),
                metric_type="daily_unique_users",
                values={"count": result.unique_users_count},
            ).model_dump()
        )

        self._metrics_producer.publish_metrics(
            ProcessedMetricEvent(
                date=str(report_date),
                metric_type="daily_event_type_count",
                values={"event_type": event.event_type, "count": result.event_type_count},
            ).model_dump()
        )

        self._metrics_producer.publish_metrics(
            ProcessedMetricEvent(
                date=str(report_date),
                metric_type="top_5_event_types",
                values={"items": result.top_5_event_types},
            ).model_dump()
        )

        logger.info(
            "Processed event event_id=%s user_id=%s event_type=%s date=%s",
            event.event_id,
            event.user_id,
            event.event_type,
            report_date,
        )
        return True

    @staticmethod
    def _parse_event(event_data: dict) -> UserActivityEvent:
        try:
            return UserActivityEvent.model_validate(event_data)
        except ValidationError as exc:
            raise ValueError(f"Invalid event payload: {exc}") from exc
