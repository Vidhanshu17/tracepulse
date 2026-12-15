from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field


class MetricsSummary(BaseModel):
    window: str
    total_requests: int
    rpm: float
    error_count: int
    error_rate_pct: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    open_incidents: int


class MetricsBucket(BaseModel):
    bucket_start: datetime
    requests: int
    errors: int
    error_rate_pct: float
    p50_ms: float
    p95_ms: float
    p99_ms: float


class SlowEndpointStat(BaseModel):
    method: str
    endpoint: str
    service_name: str
    requests: int
    error_count: int
    p95_ms: float
    avg_ms: float


class MetricsResponse(BaseModel):
    project_id: UUID
    summary: MetricsSummary
    series: list[MetricsBucket]
    slowest_endpoints: list[SlowEndpointStat]


class LogItem(BaseModel):
    id: int
    project_id: UUID
    incident_id: UUID | None
    service_name: str
    environment: str
    method: str
    endpoint: str
    status_code: int
    latency_ms: float
    level: str
    error_type: str | None
    message: str
    stack_trace: str | None
    metadata: dict[str, Any]
    created_at: datetime
    rank: float | None = None


class LogSearchResponse(BaseModel):
    items: list[LogItem]
    next_cursor: str | None
    has_more: bool
    query_time_ms: float
    total_project_logs: int
    available_services: list[str]


class IncidentResponse(BaseModel):
    id: UUID
    project_id: UUID
    fingerprint: str
    title: str
    error_type: str
    endpoint: str
    status: Literal["open", "resolved", "ignored"]
    occurrence_count: int
    first_seen_at: datetime
    last_seen_at: datetime
    latest_service_name: str | None = None
    latest_message: str | None = None
    latest_stack_trace: str | None = None


class IncidentUpdateRequest(BaseModel):
    status: Literal["open", "resolved", "ignored"]


class SimulateRequest(BaseModel):
    mode: Literal["normal", "outage", "rate_limit"] = "normal"
    count: int = Field(default=25, ge=1, le=100)


class SimulateResponse(BaseModel):
    mode: str
    sent: int
    accepted: int
    rate_limited: int
    retry_after_sec: int = 0
    rate_limit_limit: int
    rate_limit_remaining: int