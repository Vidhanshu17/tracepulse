from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

LogLevel = Literal["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"]


class TelemetryEventIn(BaseModel):
    service_name: str = Field(min_length=1, max_length=100)
    environment: str = Field(default="production", min_length=1, max_length=40)
    method: str = Field(default="GET", min_length=1, max_length=10)
    endpoint: str = Field(min_length=1, max_length=255)
    status_code: int = Field(ge=100, le=599)
    latency_ms: float = Field(ge=0.0, le=600000.0)
    level: LogLevel | None = None
    error_type: str | None = Field(default=None, max_length=120)
    message: str = Field(default="", max_length=8000)
    stack_trace: str | None = Field(default=None, max_length=32000)
    metadata: dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime | None = None

    @field_validator("method", mode="before")
    @classmethod
    def normalize_method(cls, value: Any) -> str:
        return str(value).strip().upper()

    @field_validator("level", mode="before")
    @classmethod
    def normalize_level(cls, value: Any) -> str | None:
        if value is None or str(value).strip() == "":
            return None
        normalized = str(value).strip().upper()
        if normalized == "WARNING":
            return "WARN"
        return normalized

    @model_validator(mode="after")
    def apply_defaults(self) -> "TelemetryEventIn":
        if self.level is None:
            if self.status_code >= 500 or self.error_type or self.stack_trace:
                self.level = "ERROR"
            elif self.status_code >= 400:
                self.level = "WARN"
            else:
                self.level = "INFO"

        if self.timestamp is None:
            self.timestamp = datetime.now(timezone.utc)
        elif self.timestamp.tzinfo is None:
            self.timestamp = self.timestamp.replace(tzinfo=timezone.utc)
        else:
            self.timestamp = self.timestamp.astimezone(timezone.utc)

        return self


class IngestBatchRequest(BaseModel):
    events: list[TelemetryEventIn] = Field(min_length=1, max_length=100)

    @model_validator(mode="before")
    @classmethod
    def accept_single_event_or_batch(cls, data: Any) -> Any:
        # Allow callers to send either {"events": [...]} or a single event object directly
        if isinstance(data, dict) and "events" not in data:
            return {"events": [data]}
        return data


class IngestAcceptedResponse(BaseModel):
    status: str = "accepted"
    accepted: int
    stream_ids: list[str]
    rate_limit_limit: int
    rate_limit_remaining: int