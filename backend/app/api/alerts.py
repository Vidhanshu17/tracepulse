import secrets
from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_current_user, get_owned_project
from app.database import get_db
from app.models.alert import AlertDelivery, AlertRule
from app.models.project import Project
from app.models.user import User
from app.redis_client import get_redis
from app.schemas.alert import (
    AlertDeliveryResponse,
    AlertRuleCreatedResponse,
    AlertRuleCreateRequest,
    AlertRuleResponse,
    AlertRuleUpdateRequest,
    AlertTestResponse,
)
from app.services.alerter import alert_cooldown_key, deliver_webhook

router = APIRouter(prefix="/api/v1", tags=["alerts"])


def _mask_secret(secret: str) -> str:
    if len(secret) <= 10:
        return f"{secret[:4]}***"
    return f"{secret[:10]}...{secret[-4:]}"


def _serialize_rule(rule: AlertRule) -> AlertRuleResponse:
    return AlertRuleResponse(
        id=rule.id,
        project_id=rule.project_id,
        name=rule.name,
        metric=rule.metric,
        threshold=rule.threshold,
        window_seconds=rule.window_seconds,
        cooldown_seconds=rule.cooldown_seconds,
        webhook_url=rule.webhook_url,
        webhook_secret_preview=_mask_secret(rule.webhook_secret),
        is_active=rule.is_active,
        created_at=rule.created_at,
    )


@router.get("/projects/{project_id}/alerts", response_model=list[AlertRuleResponse])
async def list_alert_rules(
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> list[AlertRuleResponse]:
    result = await db.execute(
        select(AlertRule)
        .where(AlertRule.project_id == project.id)
        .order_by(AlertRule.created_at.desc())
    )
    rules = result.scalars().all()
    return [_serialize_rule(rule) for rule in rules]


@router.post(
    "/projects/{project_id}/alerts",
    response_model=AlertRuleCreatedResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_alert_rule(
    payload: AlertRuleCreateRequest,
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> AlertRuleCreatedResponse:
    raw_secret = (
        payload.webhook_secret.strip()
        if payload.webhook_secret
        else f"whsec_{secrets.token_urlsafe(24)}"
    )

    rule = AlertRule(
        project_id=project.id,
        name=payload.name.strip(),
        metric=payload.metric,
        threshold=payload.threshold,
        window_seconds=payload.window_seconds,
        cooldown_seconds=payload.cooldown_seconds,
        webhook_url=payload.webhook_url,
        webhook_secret=raw_secret,
        is_active=payload.is_active,
    )
    db.add(rule)
    await db.commit()
    await db.refresh(rule)

    base = _serialize_rule(rule)
    return AlertRuleCreatedResponse(**base.model_dump(), webhook_secret=raw_secret)


async def _get_owned_alert_rule(
    rule_id: UUID,
    current_user: User,
    db: AsyncSession,
) -> AlertRule:
    """Return an alert rule owned by current_user or raise 404."""
    stmt = (
        select(AlertRule)
        .join(Project, Project.id == AlertRule.project_id)
        .where(AlertRule.id == rule_id, Project.user_id == current_user.id)
    )
    rule = (await db.execute(stmt)).scalar_one_or_none()
    if rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alert rule not found.")
    return rule


@router.patch("/alerts/{rule_id}", response_model=AlertRuleResponse)
async def update_alert_rule(
    rule_id: UUID,
    payload: AlertRuleUpdateRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> AlertRuleResponse:
    rule = await _get_owned_alert_rule(rule_id, current_user, db)

    update_data = payload.model_dump(exclude_unset=True)
    for field, value in update_data.items():
        setattr(rule, field, value.strip() if isinstance(value, str) else value)

    await db.commit()
    await db.refresh(rule)
    return _serialize_rule(rule)


@router.post("/alerts/{rule_id}/test", response_model=AlertTestResponse)
async def test_alert_rule(
    rule_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> AlertTestResponse:
    """Send a one-off signed test webhook for an alert rule without triggering cooldown."""
    rule = await _get_owned_alert_rule(rule_id, current_user, db)

    triggered_at = datetime.now(UTC)
    webhook_payload = {
        "event": "alert.test",
        "is_test": True,
        "rule_id": str(rule.id),
        "rule_name": rule.name,
        "project_id": str(rule.project_id),
        "metric": rule.metric,
        "threshold": rule.threshold,
        "triggered_value": rule.threshold,
        "window_seconds": rule.window_seconds,
        "cooldown_seconds": rule.cooldown_seconds,
        "window_requests": 0,
        "window_errors": 0,
        "triggered_at": triggered_at.isoformat(),
    }

    http_status, error_message, attempts = await deliver_webhook(
        url=rule.webhook_url,
        secret=rule.webhook_secret,
        payload=webhook_payload,
        event_name="alert.test",
    )

    delivery = AlertDelivery(
        rule_id=rule.id,
        project_id=rule.project_id,
        triggered_value=rule.threshold,
        payload=webhook_payload,
        http_status=http_status,
        error_message=error_message,
        attempt_count=attempts,
        delivered_at=triggered_at,
    )
    db.add(delivery)
    await db.commit()
    await db.refresh(delivery)

    return AlertTestResponse(
        delivery_id=delivery.id,
        rule_id=rule.id,
        rule_name=rule.name,
        http_status=http_status,
        error_message=error_message,
        attempt_count=attempts,
        delivered_at=delivery.delivered_at,
    )


@router.delete("/alerts/{rule_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_alert_rule(
    rule_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> Response:
    rule = await _get_owned_alert_rule(rule_id, current_user, db)

    await db.delete(rule)
    await db.commit()

    redis = get_redis()
    await redis.delete(alert_cooldown_key(rule_id))
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get("/projects/{project_id}/alerts/deliveries", response_model=list[AlertDeliveryResponse])
async def list_alert_deliveries(
    limit: int = Query(default=50, ge=1, le=200),
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> list[AlertDeliveryResponse]:
    stmt = (
        select(AlertDelivery, AlertRule.name.label("rule_name"))
        .join(AlertRule, AlertRule.id == AlertDelivery.rule_id)
        .where(AlertDelivery.project_id == project.id)
        .order_by(AlertDelivery.delivered_at.desc())
        .limit(limit)
    )
    rows = (await db.execute(stmt)).all()

    return [
        AlertDeliveryResponse(
            id=delivery.id,
            rule_id=delivery.rule_id,
            rule_name=rule_name,
            project_id=delivery.project_id,
            triggered_value=delivery.triggered_value,
            payload=delivery.payload or {},
            http_status=delivery.http_status,
            error_message=delivery.error_message,
            attempt_count=delivery.attempt_count,
            delivered_at=delivery.delivered_at,
        )
        for delivery, rule_name in rows
    ]