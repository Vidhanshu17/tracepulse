import asyncio
import hashlib
import hmac
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx
from redis.asyncio import Redis
from sqlalchemy import select, text

from app.database import AsyncSessionLocal
from app.models.alert import AlertDelivery, AlertRule

logger = logging.getLogger("tracepulse.alerter")

ALERT_COOLDOWN_PREFIX = "alert:cooldown:"
MAX_WEBHOOK_ATTEMPTS = 3
RETRY_BACKOFF_SECS = (0.5, 1.5)


def alert_cooldown_key(rule_id: UUID | str) -> str:
    return f"{ALERT_COOLDOWN_PREFIX}{rule_id}"


def compute_hmac_signature(secret: str, raw_body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


async def deliver_webhook(
    url: str,
    secret: str,
    payload: dict,
    event_name: str = "alert.triggered",
) -> tuple[int | None, str | None, int]:
    raw_body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    signature = compute_hmac_signature(secret, raw_body)
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "TracePulse-Alerts/1.0",
        "X-TracePulse-Event": event_name,
        "X-TracePulse-Timestamp": str(int(time.time())),
        "X-TracePulse-Signature": signature,
    }

    last_status: int | None = None
    last_error: str | None = None

    async with httpx.AsyncClient(timeout=5.0) as client:
        for attempt in range(1, MAX_WEBHOOK_ATTEMPTS + 1):
            try:
                response = await client.post(url, content=raw_body, headers=headers)
                last_status = response.status_code
                if 200 <= response.status_code < 300:
                    return response.status_code, None, attempt

                last_error = f"HTTP {response.status_code}: {response.text[:300]}"
                if response.status_code < 500 and response.status_code != 429:
                    return response.status_code, last_error, attempt
            except httpx.HTTPError as exc:
                last_error = f"{type(exc).__name__}: {exc}"

            if attempt < MAX_WEBHOOK_ATTEMPTS:
                await asyncio.sleep(RETRY_BACKOFF_SECS[attempt - 1])

    return last_status, last_error, MAX_WEBHOOK_ATTEMPTS


async def evaluate_project_alerts(redis: Redis, project_id: UUID) -> int:
    """
    Evaluate all active alert rules for a project in an isolated DB session.
    Returns the number of webhooks fired.
    """
    fired_count = 0

    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(AlertRule).where(
                AlertRule.project_id == project_id,
                AlertRule.is_active.is_(True),
            )
        )
        rules = list(result.scalars().all())
        if not rules:
            return 0

        # Query PostgreSQL once per unique lookback window
        stats_by_window: dict[int, dict[str, float | int]] = {}
        now = datetime.now(UTC)
        metric_sql = text("""
            SELECT
                COUNT(*)::BIGINT AS total_requests,
                COUNT(*) FILTER (WHERE status_code >= 500)::BIGINT AS error_count,
                COALESCE(
                    percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms),
                    0
                )::DOUBLE PRECISION AS p95_ms
            FROM telemetry_events
            WHERE project_id = :project_id
              AND created_at >= :since
        """)

        for window_sec in {rule.window_seconds for rule in rules}:
            since = now - timedelta(seconds=window_sec)
            row = (
                await session.execute(
                    metric_sql,
                    {"project_id": project_id, "since": since},
                )
            ).mappings().one()
            stats_by_window[window_sec] = {
                "total_requests": int(row["total_requests"]),
                "error_count": int(row["error_count"]),
                "p95_ms": float(row["p95_ms"]),
            }

        for rule in rules:
            stats = stats_by_window[rule.window_seconds]
            total_requests = int(stats["total_requests"])
            error_count = int(stats["error_count"])
            p95_ms = float(stats["p95_ms"])

            if total_requests == 0:
                continue

            if rule.metric == "error_count":
                current_value = float(error_count)
            elif rule.metric == "error_rate_pct":
                current_value = round((error_count / total_requests) * 100.0, 2)
            elif rule.metric == "p95_latency_ms":
                current_value = round(p95_ms, 2)
            else:
                continue

            if current_value < rule.threshold:
                continue

            # Atomic Redis cooldown lock prevents alert storms across bursts or replicas
            lock_key = alert_cooldown_key(rule.id)
            acquired = await redis.set(lock_key, "1", nx=True, ex=rule.cooldown_seconds)
            if not acquired:
                logger.info(
                    "Suppressed alert '%s' (rule=%s) — cooldown active",
                    rule.name,
                    rule.id,
                )
                continue

            triggered_at = datetime.now(UTC)
            webhook_payload = {
                "event": "alert.triggered",
                "rule_id": str(rule.id),
                "rule_name": rule.name,
                "project_id": str(project_id),
                "metric": rule.metric,
                "threshold": rule.threshold,
                "triggered_value": current_value,
                "window_seconds": rule.window_seconds,
                "cooldown_seconds": rule.cooldown_seconds,
                "window_requests": total_requests,
                "window_errors": error_count,
                "triggered_at": triggered_at.isoformat(),
            }

            http_status, error_message, attempts = await deliver_webhook(
                url=rule.webhook_url,
                secret=rule.webhook_secret,
                payload=webhook_payload,
            )

            delivery = AlertDelivery(
                rule_id=rule.id,
                project_id=project_id,
                triggered_value=current_value,
                payload=webhook_payload,
                http_status=http_status,
                error_message=error_message,
                attempt_count=attempts,
                delivered_at=triggered_at,
            )
            session.add(delivery)
            await session.commit()
            fired_count += 1

            logger.info(
                "Alert delivered | rule='%s' | metric=%s | value=%s >= %s | status=%s | attempts=%d",
                rule.name,
                rule.metric,
                current_value,
                rule.threshold,
                http_status,
                attempts,
            )

            try:
                await redis.publish(
                    f"telemetry:{project_id}",
                    json.dumps(
                        {
                            "type": "alert_triggered",
                            "project_id": str(project_id),
                            "rule_id": str(rule.id),
                            "rule_name": rule.name,
                            "metric": rule.metric,
                            "threshold": rule.threshold,
                            "triggered_value": current_value,
                            "http_status": http_status,
                            "triggered_at": triggered_at.isoformat(),
                        }
                    ),
                )
            except Exception:
                logger.exception("Failed publishing alert_triggered frame to Redis Pub/Sub")

    return fired_count