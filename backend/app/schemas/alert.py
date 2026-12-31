from datetime import datetime
from typing import Any, Literal
from urllib.parse import urlparse
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

AlertMetric = Literal["error_rate_pct", "p95_latency_ms", "error_count"]


def _validate_http_url(value: str) -> str:
    cleaned = value.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("webhook_url must be a valid http:// or https:// URL.")
    return cleaned


class AlertRuleCreateRequest(BaseModel):
    name: str = Field(min_length=2, max_length=120)
    metric: AlertMetric
    threshold: float = Field(gt=0)
    window_seconds: int = Field(default=120, ge=10, le=3600)
    cooldown_seconds: int = Field(default=300, ge=10, le=86400)
    webhook_url: str = Field(min_length=8, max_length=2000)
    webhook_secret: str | None = Field(default=None, min_length=8, max_length=256)
    is_active: bool = True

    @field_validator("webhook_url")
    @classmethod
    def check_url(cls, value: str) -> str:
        return _validate_http_url(value)


class AlertRuleUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=120)
    threshold: float | None = Field(default=None, gt=0)
    window_seconds: int | None = Field(default=None, ge=10, le=3600)
    cooldown_seconds: int | None = Field(default=None, ge=10, le=86400)
    webhook_url: str | None = Field(default=None, min_length=8, max_length=2000)
    is_active: bool | None = None

    @field_validator("webhook_url")
    @classmethod
    def check_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _validate_http_url(value)


class AlertRuleResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    project_id: UUID
    name: str
    metric: AlertMetric
    threshold: float
    window_seconds: int
    cooldown_seconds: int
    webhook_url: str
    webhook_secret_preview: str
    is_active: bool
    created_at: datetime


class AlertRuleCreatedResponse(AlertRuleResponse):
    webhook_secret: str


class AlertDeliveryResponse(BaseModel):
    id: UUID
    rule_id: UUID
    rule_name: str
    project_id: UUID
    triggered_value: float
    payload: dict[str, Any]
    http_status: int | None
    error_message: str | None
    attempt_count: int
    delivered_at: datetime


class AlertTestResponse(BaseModel):
    delivery_id: UUID
    rule_id: UUID
    rule_name: str
    http_status: int | None
    error_message: str | None
    attempt_count: int
    delivered_at: datetime