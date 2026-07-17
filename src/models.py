from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class UserActivityEvent(BaseModel):
    event_id: str = Field(min_length=1)
    user_id: str = Field(min_length=1)
    event_type: str = Field(min_length=1)
    timestamp: datetime
    details: dict[str, Any] = Field(default_factory=dict)


class ProcessedMetricEvent(BaseModel):
    date: str
    metric_type: str
    values: dict[str, Any]
