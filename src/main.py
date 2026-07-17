from __future__ import annotations

import logging
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from config.settings import get_settings
from src.consumer import UserActivityConsumer
from src.db_manager import DBManager
from src.processor import EventProcessor
from src.producer import DLQProducer, MetricsProducer

settings = get_settings()
logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)


db_manager = DBManager(settings.db_dsn)
metrics_producer = MetricsProducer(settings.kafka_bootstrap_servers, settings.processed_metrics_topic)
dlq_producer = DLQProducer(settings.kafka_bootstrap_servers, settings.dlq_topic)
processor = EventProcessor(db_manager=db_manager, metrics_producer=metrics_producer)
consumer = UserActivityConsumer(
    kafka_broker=settings.kafka_bootstrap_servers,
    topic=settings.raw_events_topic,
    group_id=settings.kafka_consumer_group_id,
    processor=processor,
    dlq_producer=dlq_producer,
)

consumer_thread: threading.Thread | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    global consumer_thread
    consumer_thread = threading.Thread(target=consumer.start_consuming, daemon=True)
    consumer_thread.start()
    logger.info("User activity processor started")

    yield

    consumer.stop()
    metrics_producer.close()
    dlq_producer.close()
    logger.info("User activity processor stopped")


app = FastAPI(title="User Activity Processor", lifespan=lifespan)


@app.get("/health")
def health() -> dict:
    db_ok = db_manager.health_check()
    kafka_ok = metrics_producer.health_check() and dlq_producer.health_check()

    if not db_ok or not kafka_ok:
        raise HTTPException(
            status_code=503,
            detail={"status": "unhealthy", "db": db_ok, "kafka": kafka_ok},
        )

    return {"status": "healthy", "db": db_ok, "kafka": kafka_ok}
