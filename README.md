# Event-Driven User Activity Processor with Apache Kafka

## Overview

This project implements a production-oriented backend microservice that processes real-time user activity events using Event-Driven Architecture (EDA).

The service consumes raw events from Kafka, performs idempotent daily aggregations, stores results in PostgreSQL, publishes updated metrics to an output Kafka topic, and routes malformed/failed events to a DLQ topic.

## Tech Stack

- Python 3.12
- FastAPI (health endpoint)
- Apache Kafka + Zookeeper
- PostgreSQL
- Docker / Docker Compose
- Pytest (unit + integration tests)

## Project Structure

```text
.
├── config/
│   └── settings.py
├── src/
│   ├── main.py
│   ├── consumer.py
│   ├── processor.py
│   ├── producer.py
│   ├── db_manager.py
│   ├── models.py
│   └── sample_event_producer.py
├── tests/
│   ├── unit/
│   └── integration/
├── docker-compose.yml
├── Dockerfile
├── init.sql
├── .env.example
├── requirements.txt
└── README.md
```

## Architecture

### Topics

- `raw_user_activities`: input stream for raw user events.
- `processed_user_metrics`: output stream for derived metrics.
- `dlq_user_activities`: malformed/failed messages for inspection.

### Core Components

- `UserActivityConsumer`: consumes raw events and handles JSON errors.
- `EventProcessor`: validates schema, enforces idempotency, updates aggregates, publishes metric updates.
- `DBManager`: transaction-safe PostgreSQL operations and aggregate queries.
- `MetricsProducer`: publishes derived metric events.
- `DLQProducer`: publishes failed payloads with error context.

### Idempotency Strategy

Each incoming event must include a unique `event_id`.

`processed_events` table is used as an idempotency ledger:
- Insert `event_id` with `ON CONFLICT DO NOTHING`.
- If already present, the event is skipped.
- If new, daily aggregates are updated exactly once.

### Daily Aggregation Strategy

- `daily_unique_users`: per-day unique user count.
- `daily_user_seen`: helper table to ensure a user is only counted once per day.
- `daily_event_type_counts`: incremental count per `(date, event_type)`.
- Top 5 event types are derived using `ORDER BY event_count DESC LIMIT 5`.

## Event Schema

Input payload (`raw_user_activities`):

```json
{
	"event_id": "uuid-1234-abcd-efgh",
	"user_id": "user_001",
	"event_type": "page_view",
	"timestamp": "2023-10-27T10:00:00Z",
	"details": {
		"page_url": "/products/xyz",
		"referrer": "/home"
	}
}
```

Output payload examples (`processed_user_metrics`):

```json
{
	"date": "2026-07-16",
	"metric_type": "daily_unique_users",
	"values": { "count": 42 }
}
```

```json
{
	"date": "2026-07-16",
	"metric_type": "daily_event_type_count",
	"values": { "event_type": "click", "count": 113 }
}
```

```json
{
	"date": "2026-07-16",
	"metric_type": "top_5_event_types",
	"values": {
		"items": [
			{ "event_type": "click", "event_count": 113 },
			{ "event_type": "page_view", "event_count": 91 }
		]
	}
}
```

## Database Schema

Defined in `init.sql`:

- `daily_unique_users(report_date PK, unique_users_count)`
- `daily_event_type_counts(report_date, event_type, event_count, PK(report_date, event_type))`
- `processed_events(event_id PK, processed_at)`
- `daily_user_seen(report_date, user_id, PK(report_date, user_id))`

## Setup and Run

### 1. Configure environment

Copy `.env.example` to `.env` if you want local overrides.

### 2. Build and start services

```bash
docker compose up -d --build
```

### 3. Verify health

```bash
curl -f http://localhost:8000/health
```

Expected response:

```json
{
	"status": "healthy",
	"db": true,
	"kafka": true
}
```

## API

### `GET /health`

- `200 OK`: service can reach Kafka and PostgreSQL.
- `503 Service Unavailable`: one or more dependencies are unavailable.

## Produce a Sample Event

Run from the application container:

```bash
docker compose exec user_activity_processor python -m src.sample_event_producer
```

## Testing

### Unit tests

```bash
docker compose exec user_activity_processor pytest tests/unit/ -q
```

### Integration tests

Integration tests expect the full stack to be running and accessible from host ports.

```bash
docker compose exec user_activity_processor pytest tests/integration/ -q
```

## Error Handling and Resilience

- Malformed JSON is sent to `dlq_user_activities` with error reason and timestamp.
- Validation/processing failures are sent to DLQ and logged.
- Duplicate events are ignored safely (idempotent behavior).
- Aggregation updates run inside DB transactions.
- Kafka producers use retries and `acks=all`.

## Operational Notes

- Services include Docker health checks.
- Kafka topics are explicitly created by `kafka-init` service.
- Configuration is fully environment-driven.

## Common Commands

```bash
docker compose logs -f user_activity_processor
docker compose ps
docker compose down -v
```

## Design Decisions Summary

- Chose PostgreSQL for transactional consistency and atomic upserts.
- Kept processor single-responsibility and event-driven.
- Added helper table (`daily_user_seen`) to ensure accurate unique-user counting.
- Prioritized resilience through DLQ routing and robust logging.
