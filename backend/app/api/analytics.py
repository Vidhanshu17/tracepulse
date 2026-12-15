import base64
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_current_user, get_owned_project
from app.database import get_db
from app.models.incident import Incident
from app.models.project import Project
from app.models.user import User
from app.redis_client import get_redis
from app.schemas.analytics import (
    IncidentResponse,
    IncidentUpdateRequest,
    LogItem,
    LogSearchResponse,
    MetricsBucket,
    MetricsResponse,
    MetricsSummary,
    SimulateRequest,
    SimulateResponse,
    SlowEndpointStat,
)
from app.schemas.ingest import TelemetryEventIn
from app.services.ingestion import ingest_to_stream

router = APIRouter(prefix="/api/v1", tags=["analytics"])

WINDOW_CONFIG: dict[str, tuple[int, int]] = {
    "5m": (5, 30),
    "15m": (15, 60),
    "1h": (60, 300),
    "6h": (360, 900),
    "24h": (1440, 3600),
}


def _encode_cursor(created_at: datetime, event_id: int) -> str:
    raw = json.dumps({"ts": created_at.isoformat(), "id": event_id}).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_cursor(cursor: str) -> tuple[datetime, int]:
    try:
        decoded = base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
        data = json.loads(decoded)
        ts = datetime.fromisoformat(data["ts"])
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        event_id = int(data["id"])
        return ts, event_id
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid pagination cursor.",
        ) from exc


@router.get("/projects/{project_id}/metrics", response_model=MetricsResponse)
async def get_project_metrics(
    window: Literal["5m", "15m", "1h", "6h", "24h"] = Query(default="15m"),
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> MetricsResponse:
    minutes, bucket_sec = WINDOW_CONFIG[window]
    since = datetime.now(timezone.utc) - timedelta(minutes=minutes)

    summary_sql = text("""
        SELECT
            COUNT(*)::BIGINT AS total_requests,
            COUNT(*) FILTER (WHERE status_code >= 500)::BIGINT AS error_count,
            COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms), 0)::DOUBLE PRECISION AS p50_ms,
            COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms), 0)::DOUBLE PRECISION AS p95_ms,
            COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms), 0)::DOUBLE PRECISION AS p99_ms
        FROM telemetry_events
        WHERE project_id = :project_id
          AND created_at >= :since
    """)
    summary_row = (
        await db.execute(summary_sql, {"project_id": project.id, "since": since})
    ).mappings().one()

    open_inc_sql = text("""
        SELECT COUNT(*)::BIGINT AS open_count
        FROM incidents
        WHERE project_id = :project_id AND status = 'open'
    """)
    open_incidents = int(
        (await db.execute(open_inc_sql, {"project_id": project.id})).scalar_one()
    )

    series_sql = text("""
        SELECT
            to_timestamp(floor(extract(epoch FROM created_at) / :bucket_sec) * :bucket_sec) AS bucket_start,
            COUNT(*)::BIGINT AS requests,
            COUNT(*) FILTER (WHERE status_code >= 500)::BIGINT AS errors,
            COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms), 0)::DOUBLE PRECISION AS p50_ms,
            COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms), 0)::DOUBLE PRECISION AS p95_ms,
            COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms), 0)::DOUBLE PRECISION AS p99_ms
        FROM telemetry_events
        WHERE project_id = :project_id
          AND created_at >= :since
        GROUP BY bucket_start
        ORDER BY bucket_start ASC
    """)
    series_rows = (
        await db.execute(
            series_sql,
            {"project_id": project.id, "since": since, "bucket_sec": bucket_sec},
        )
    ).mappings().all()

    slowest_sql = text("""
        SELECT
            method,
            endpoint,
            service_name,
            COUNT(*)::BIGINT AS requests,
            COUNT(*) FILTER (WHERE status_code >= 500)::BIGINT AS error_count,
            COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms), 0)::DOUBLE PRECISION AS p95_ms,
            COALESCE(AVG(latency_ms), 0)::DOUBLE PRECISION AS avg_ms
        FROM telemetry_events
        WHERE project_id = :project_id
          AND created_at >= :since
        GROUP BY method, endpoint, service_name
        ORDER BY p95_ms DESC
        LIMIT 5
    """)
    slowest_rows = (
        await db.execute(slowest_sql, {"project_id": project.id, "since": since})
    ).mappings().all()

    total_requests = int(summary_row["total_requests"])
    error_count = int(summary_row["error_count"])
    error_rate_pct = round((error_count / total_requests) * 100.0, 2) if total_requests > 0 else 0.0
    rpm = round(total_requests / minutes, 2)

    return MetricsResponse(
        project_id=project.id,
        summary=MetricsSummary(
            window=window,
            total_requests=total_requests,
            rpm=rpm,
            error_count=error_count,
            error_rate_pct=error_rate_pct,
            p50_ms=round(float(summary_row["p50_ms"]), 2),
            p95_ms=round(float(summary_row["p95_ms"]), 2),
            p99_ms=round(float(summary_row["p99_ms"]), 2),
            open_incidents=open_incidents,
        ),
        series=[
            MetricsBucket(
                bucket_start=row["bucket_start"],
                requests=int(row["requests"]),
                errors=int(row["errors"]),
                error_rate_pct=round((int(row["errors"]) / int(row["requests"])) * 100.0, 2)
                if int(row["requests"]) > 0
                else 0.0,
                p50_ms=round(float(row["p50_ms"]), 2),
                p95_ms=round(float(row["p95_ms"]), 2),
                p99_ms=round(float(row["p99_ms"]), 2),
            )
            for row in series_rows
        ],
        slowest_endpoints=[
            SlowEndpointStat(
                method=row["method"],
                endpoint=row["endpoint"],
                service_name=row["service_name"],
                requests=int(row["requests"]),
                error_count=int(row["error_count"]),
                p95_ms=round(float(row["p95_ms"]), 2),
                avg_ms=round(float(row["avg_ms"]), 2),
            )
            for row in slowest_rows
        ],
    )


@router.get("/projects/{project_id}/logs", response_model=LogSearchResponse)
async def search_project_logs(
    q: str | None = Query(default=None, max_length=200),
    level: str | None = Query(default=None, max_length=16),
    status_code: int | None = Query(default=None, ge=100, le=599),
    status_class: Literal["2xx", "3xx", "4xx", "5xx"] | None = Query(default=None),
    service_name: str | None = Query(default=None, max_length=100),
    incident_id: UUID | None = Query(default=None),
    cursor: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> LogSearchResponse:
    where_clauses = ["project_id = :project_id"]
    params: dict = {"project_id": project.id, "limit_plus_one": limit + 1}

    search_term = q.strip() if q else ""
    if search_term:
        where_clauses.append("search_vector @@ plainto_tsquery('english', :q)")
        params["q"] = search_term
        rank_select = "ts_rank(search_vector, plainto_tsquery('english', :q))::DOUBLE PRECISION AS rank"
    else:
        rank_select = "NULL::DOUBLE PRECISION AS rank"

    if level:
        where_clauses.append("level = :level")
        params["level"] = level.strip().upper()

    if status_code is not None:
        where_clauses.append("status_code = :status_code")
        params["status_code"] = status_code
    elif status_class:
        base = int(status_class[0]) * 100
        where_clauses.append("status_code >= :status_min AND status_code < :status_max")
        params["status_min"] = base
        params["status_max"] = base + 100

    if service_name:
        where_clauses.append("service_name = :service_name")
        params["service_name"] = service_name.strip()

    if incident_id is not None:
        where_clauses.append("incident_id = :incident_id")
        params["incident_id"] = incident_id

    if cursor:
        cursor_ts, cursor_id = _decode_cursor(cursor)
        where_clauses.append("(created_at, id) < (:cursor_ts, :cursor_id)")
        params["cursor_ts"] = cursor_ts
        params["cursor_id"] = cursor_id

    where_sql = " AND ".join(where_clauses)
    query_sql = text(f"""
        SELECT
            id,
            project_id,
            incident_id,
            service_name,
            environment,
            method,
            endpoint,
            status_code,
            latency_ms,
            level,
            error_type,
            message,
            stack_trace,
            metadata,
            created_at,
            {rank_select}
        FROM telemetry_events
        WHERE {where_sql}
        ORDER BY created_at DESC, id DESC
        LIMIT :limit_plus_one
    """)

    started = time.perf_counter()
    rows = (await db.execute(query_sql, params)).mappings().all()
    query_time_ms = round((time.perf_counter() - started) * 1000.0, 2)

    has_more = len(rows) > limit
    page_rows = rows[:limit]
    next_cursor = (
        _encode_cursor(page_rows[-1]["created_at"], int(page_rows[-1]["id"]))
        if has_more and page_rows
        else None
    )

    total_sql = text("SELECT COUNT(*)::BIGINT FROM telemetry_events WHERE project_id = :project_id")
    total_project_logs = int((await db.execute(total_sql, {"project_id": project.id})).scalar_one())

    services_sql = text("""
        SELECT DISTINCT service_name
        FROM telemetry_events
        WHERE project_id = :project_id
        ORDER BY service_name ASC
        LIMIT 50
    """)
    available_services = list(
        (await db.execute(services_sql, {"project_id": project.id})).scalars().all()
    )

    items = [
        LogItem(
            id=int(r["id"]),
            project_id=r["project_id"],
            incident_id=r["incident_id"],
            service_name=r["service_name"],
            environment=r["environment"],
            method=r["method"],
            endpoint=r["endpoint"],
            status_code=int(r["status_code"]),
            latency_ms=float(r["latency_ms"]),
            level=r["level"],
            error_type=r["error_type"],
            message=r["message"],
            stack_trace=r["stack_trace"],
            metadata=r["metadata"] or {},
            created_at=r["created_at"],
            rank=round(float(r["rank"]), 4) if r["rank"] is not None else None,
        )
        for r in page_rows
    ]

    return LogSearchResponse(
        items=items,
        next_cursor=next_cursor,
        has_more=has_more,
        query_time_ms=query_time_ms,
        total_project_logs=total_project_logs,
        available_services=available_services,
    )


@router.get("/projects/{project_id}/incidents", response_model=list[IncidentResponse])
async def list_project_incidents(
    status_filter: Literal["all", "open", "resolved", "ignored"] = Query(default="all", alias="status"),
    sort: Literal["last_seen", "occurrences"] = Query(default="last_seen"),
    limit: int = Query(default=50, ge=1, le=200),
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> list[IncidentResponse]:
    where_clauses = ["i.project_id = :project_id"]
    params: dict = {"project_id": project.id, "limit": limit}

    if status_filter != "all":
        where_clauses.append("i.status = :status_filter")
        params["status_filter"] = status_filter

    order_sql = (
        "i.occurrence_count DESC, i.last_seen_at DESC"
        if sort == "occurrences"
        else "i.last_seen_at DESC"
    )

    sql = text(f"""
        SELECT
            i.id,
            i.project_id,
            i.fingerprint,
            i.title,
            i.error_type,
            i.endpoint,
            i.status,
            i.occurrence_count,
            i.first_seen_at,
            i.last_seen_at,
            latest.service_name AS latest_service_name,
            latest.message AS latest_message,
            latest.stack_trace AS latest_stack_trace
        FROM incidents i
        LEFT JOIN LATERAL (
            SELECT te.service_name, te.message, te.stack_trace
            FROM telemetry_events te
            WHERE te.incident_id = i.id
            ORDER BY te.created_at DESC, te.id DESC
            LIMIT 1
        ) latest ON TRUE
        WHERE {' AND '.join(where_clauses)}
        ORDER BY {order_sql}
        LIMIT :limit
    """)

    rows = (await db.execute(sql, params)).mappings().all()
    return [IncidentResponse(**dict(row)) for row in rows]


@router.patch("/incidents/{incident_id}", response_model=IncidentResponse)
async def update_incident_status(
    incident_id: UUID,
    payload: IncidentUpdateRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> IncidentResponse:
    stmt = (
        select(Incident)
        .join(Project, Project.id == Incident.project_id)
        .where(Incident.id == incident_id, Project.user_id == current_user.id)
    )
    incident = (await db.execute(stmt)).scalar_one_or_none()
    if incident is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Incident not found.",
        )

    incident.status = payload.status
    await db.commit()
    await db.refresh(incident)

    latest_sql = text("""
        SELECT service_name, message, stack_trace
        FROM telemetry_events
        WHERE incident_id = :incident_id
        ORDER BY created_at DESC, id DESC
        LIMIT 1
    """)
    latest = (await db.execute(latest_sql, {"incident_id": incident.id})).mappings().first()

    return IncidentResponse(
        id=incident.id,
        project_id=incident.project_id,
        fingerprint=incident.fingerprint,
        title=incident.title,
        error_type=incident.error_type,
        endpoint=incident.endpoint,
        status=incident.status,
        occurrence_count=incident.occurrence_count,
        first_seen_at=incident.first_seen_at,
        last_seen_at=incident.last_seen_at,
        latest_service_name=latest["service_name"] if latest else None,
        latest_message=latest["message"] if latest else None,
        latest_stack_trace=latest["stack_trace"] if latest else None,
    )


def _build_simulated_events(mode: str, count: int) -> list[TelemetryEventIn]:
    normal_routes = [
        ("orders-api", "GET", "/api/v1/orders", 200, (18.0, 95.0), "Orders list fetched"),
        ("orders-api", "POST", "/api/v1/checkout", 201, (65.0, 210.0), "Checkout completed"),
        ("payments-api", "POST", "/api/v1/charges", 200, (80.0, 240.0), "Card authorized"),
        ("auth-service", "POST", "/api/v1/token", 200, (12.0, 55.0), "JWT issued"),
        ("inventory-api", "GET", "/api/v1/stock", 200, (15.0, 75.0), "Stock availability checked"),
        ("orders-api", "GET", "/api/v1/orders/404", 404, (10.0, 35.0), "Order not found"),
    ]

    events: list[TelemetryEventIn] = []
    now = datetime.now(timezone.utc)

    if mode == "outage":
        for i in range(count):
            ts = now - timedelta(milliseconds=random.randint(0, 1500))
            if i % 5 == 0:
                svc, method, ep, code, lat_range, msg = random.choice(normal_routes[:4])
                events.append(
                    TelemetryEventIn(
                        service_name=svc,
                        method=method,
                        endpoint=ep,
                        status_code=code,
                        latency_ms=round(random.uniform(*lat_range), 2),
                        message=f"{msg} (req={uuid.uuid4().hex[:8]})",
                        metadata={"simulated": True, "mode": "outage"},
                        timestamp=ts,
                    )
                )
            elif i % 2 == 0:
                order_id = random.randint(10000, 99999)
                user_uid = str(uuid.uuid4())
                hex_addr = f"0x7f9a2c{random.randint(16, 255):02x}"
                events.append(
                    TelemetryEventIn(
                        service_name="orders-api",
                        method="POST",
                        endpoint="/api/v1/checkout",
                        status_code=500,
                        latency_ms=round(random.uniform(680.0, 1450.0), 2),
                        level="ERROR",
                        error_type="PaymentGatewayTimeout",
                        message=f"Order {order_id} failed for user {user_uid} at {hex_addr}",
                        stack_trace=(
                            'Traceback (most recent call last):\n'
                            '  File "/app/checkout.py", line 88, in charge_card\n'
                            '    raise PaymentGatewayTimeout("Upstream Stripe gateway timed out")'
                        ),
                        metadata={"simulated": True, "mode": "outage", "region": "ap-south-1"},
                        timestamp=ts,
                    )
                )
            else:
                conn_id = random.randint(100, 999)
                events.append(
                    TelemetryEventIn(
                        service_name="inventory-api",
                        method="POST",
                        endpoint="/api/v1/stock/reserve",
                        status_code=503,
                        latency_ms=round(random.uniform(950.0, 2100.0), 2),
                        level="ERROR",
                        error_type="DatabasePoolExhausted",
                        message=f"Asyncpg pool timeout waiting for connection {conn_id}",
                        stack_trace=(
                            'Traceback (most recent call last):\n'
                            '  File "/app/inventory/repo.py", line 142, in reserve_sku\n'
                            '    raise DatabasePoolExhausted("QueuePool limit of 20 reached")'
                        ),
                        metadata={"simulated": True, "mode": "outage", "region": "ap-south-1"},
                        timestamp=ts,
                    )
                )
        return events

    for _ in range(count):
        svc, method, ep, code, lat_range, msg = random.choice(normal_routes)
        events.append(
            TelemetryEventIn(
                service_name=svc,
                method=method,
                endpoint=ep,
                status_code=code,
                latency_ms=round(random.uniform(*lat_range), 2),
                message=f"{msg} (trace={uuid.uuid4().hex[:8]})",
                metadata={"simulated": True, "mode": mode},
                timestamp=now - timedelta(milliseconds=random.randint(0, 1500)),
            )
        )
    return events


@router.post("/projects/{project_id}/simulate", response_model=SimulateResponse)
async def simulate_project_traffic(
    payload: SimulateRequest,
    project: Project = Depends(get_owned_project),
) -> SimulateResponse:
    redis = get_redis()

    if payload.mode == "rate_limit":
        # Push small chunks until we breach the project's real Redis Lua sliding window
        target_total = min(project.rate_limit_rpm + 20, 600)
        chunk_size = 20
        sent = 0
        accepted = 0
        rate_limited = 0
        last_retry_after = 0
        last_remaining = project.rate_limit_rpm

        while sent < target_total:
            batch_len = min(chunk_size, target_total - sent)
            batch = _build_simulated_events("normal", batch_len)
            rate_result, stream_ids = await ingest_to_stream(
                redis=redis,
                project_id=project.id,
                rate_limit_rpm=project.rate_limit_rpm,
                events=batch,
            )
            sent += batch_len
            last_remaining = rate_result.remaining
            if rate_result.allowed:
                accepted += len(stream_ids)
            else:
                rate_limited += batch_len
                last_retry_after = rate_result.retry_after_sec

        return SimulateResponse(
            mode="rate_limit",
            sent=sent,
            accepted=accepted,
            rate_limited=rate_limited,
            retry_after_sec=last_retry_after,
            rate_limit_limit=project.rate_limit_rpm,
            rate_limit_remaining=last_remaining,
        )

    events = _build_simulated_events(payload.mode, payload.count)
    rate_result, stream_ids = await ingest_to_stream(
        redis=redis,
        project_id=project.id,
        rate_limit_rpm=project.rate_limit_rpm,
        events=events,
    )

    return SimulateResponse(
        mode=payload.mode,
        sent=len(events),
        accepted=len(stream_ids) if rate_result.allowed else 0,
        rate_limited=0 if rate_result.allowed else len(events),
        retry_after_sec=rate_result.retry_after_sec,
        rate_limit_limit=rate_result.limit,
        rate_limit_remaining=rate_result.remaining,
    )