import secrets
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
)
from app.services.alerter import alert_cooldown_key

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


@router.patch("/alerts/{rule_id}", response_model=AlertRuleResponse)
async def update_alert_rule(
    rule_id: UUID,
    payload: AlertRuleUpdateRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> AlertRuleResponse:
    stmt = (
        select(AlertRule)
        .join(Project, Project.id == AlertRule.project_id)
        .where(AlertRule.id == rule_id, Project.user_id == current_user.id)
    )
    rule = (await db.execute(stmt)).scalar_one_or_none()
    if rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alert rule not found.")

    update_data = payload.model_dump(exclude_unset=True)
    for field, value in update_data.items():
        setattr(rule, field, value.strip() if isinstance(value, str) else value)

    await db.commit()
    await db.refresh(rule)
    return _serialize_rule(rule)


@router.delete("/alerts/{rule_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_alert_rule(
    rule_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> Response:
    stmt = (
        select(AlertRule)
        .join(Project, Project.id == AlertRule.project_id)
        .where(AlertRule.id == rule_id, Project.user_id == current_user.id)
    )
    rule = (await db.execute(stmt)).scalar_one_or_none()
    if rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alert rule not found.")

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