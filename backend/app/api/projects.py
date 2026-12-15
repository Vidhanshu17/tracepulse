import secrets
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Response, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_current_user, get_owned_project
from app.database import get_db
from app.models.incident import Incident
from app.models.project import Project
from app.models.user import User
from app.redis_client import get_redis
from app.schemas.project import (
    ProjectCreatedResponse,
    ProjectCreateRequest,
    ProjectResponse,
    RotateKeyResponse,
)
from app.services.security import api_key_cache_key, generate_api_key, slugify

router = APIRouter(prefix="/api/v1/projects", tags=["projects"])


@router.get("", response_model=list[ProjectResponse])
async def list_projects(
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> list[ProjectResponse]:
    open_incidents_subq = (
        select(
            Incident.project_id,
            func.count(Incident.id).label("open_count"),
        )
        .where(Incident.status == "open")
        .group_by(Incident.project_id)
        .subquery()
    )

    stmt = (
        select(Project, func.coalesce(open_incidents_subq.c.open_count, 0).label("open_count"))
        .outerjoin(open_incidents_subq, Project.id == open_incidents_subq.c.project_id)
        .where(Project.user_id == current_user.id)
        .order_by(Project.created_at.desc())
    )
    rows = (await db.execute(stmt)).all()

    return [
        ProjectResponse(
            id=project.id,
            name=project.name,
            slug=project.slug,
            api_key_prefix=project.api_key_prefix,
            rate_limit_rpm=project.rate_limit_rpm,
            open_incidents_count=int(open_count),
            created_at=project.created_at,
        )
        for project, open_count in rows
    ]


@router.post("", response_model=ProjectCreatedResponse, status_code=status.HTTP_201_CREATED)
async def create_project(
    payload: ProjectCreateRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> ProjectCreatedResponse:
    base_slug = slugify(payload.name)
    slug = base_slug

    existing = await db.execute(
        select(Project.id).where(Project.user_id == current_user.id, Project.slug == slug)
    )
    if existing.scalar_one_or_none() is not None:
        slug = f"{base_slug}-{secrets.token_hex(2)}"

    raw_key, prefix, key_hash = generate_api_key()
    project = Project(
        user_id=current_user.id,
        name=payload.name.strip(),
        slug=slug,
        api_key_prefix=prefix,
        api_key_hash=key_hash,
        rate_limit_rpm=payload.rate_limit_rpm,
    )
    db.add(project)
    await db.commit()
    await db.refresh(project)

    return ProjectCreatedResponse(
        id=project.id,
        name=project.name,
        slug=project.slug,
        api_key_prefix=project.api_key_prefix,
        rate_limit_rpm=project.rate_limit_rpm,
        open_incidents_count=0,
        created_at=project.created_at,
        api_key=raw_key,
    )


@router.get("/{project_id}", response_model=ProjectResponse)
async def get_project(
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> ProjectResponse:
    count_stmt = select(func.count(Incident.id)).where(
        Incident.project_id == project.id,
        Incident.status == "open",
    )
    open_count = (await db.execute(count_stmt)).scalar_one()

    return ProjectResponse(
        id=project.id,
        name=project.name,
        slug=project.slug,
        api_key_prefix=project.api_key_prefix,
        rate_limit_rpm=project.rate_limit_rpm,
        open_incidents_count=int(open_count),
        created_at=project.created_at,
    )


@router.post("/{project_id}/rotate-key", response_model=RotateKeyResponse)
async def rotate_project_key(
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> RotateKeyResponse:
    old_hash = project.api_key_hash
    raw_key, prefix, new_hash = generate_api_key()

    project.api_key_prefix = prefix
    project.api_key_hash = new_hash
    await db.commit()

    redis = get_redis()
    await redis.delete(api_key_cache_key(old_hash))

    return RotateKeyResponse(
        project_id=project.id,
        api_key=raw_key,
        api_key_prefix=prefix,
    )


@router.delete("/{project_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_project(
    project: Project = Depends(get_owned_project),
    db: AsyncSession = Depends(get_db),
) -> Response:
    old_hash = project.api_key_hash
    await db.delete(project)
    await db.commit()

    redis = get_redis()
    await redis.delete(api_key_cache_key(old_hash))
    return Response(status_code=status.HTTP_204_NO_CONTENT)