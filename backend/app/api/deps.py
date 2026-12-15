import json
from dataclasses import dataclass
from uuid import UUID

from fastapi import Depends, HTTPException, status
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import get_db
from app.models.project import Project
from app.models.user import User
from app.redis_client import get_redis
from app.services.security import api_key_cache_key, decode_access_token, hash_api_key

bearer_scheme = HTTPBearer(auto_error=False)
api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


@dataclass(slots=True)
class ProjectAuthContext:
    project_id: UUID
    name: str
    rate_limit_rpm: int


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    db: AsyncSession = Depends(get_db),
) -> User:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid authentication credentials.",
        )

    payload = decode_access_token(credentials.credentials)
    if payload is None or "sub" not in payload:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired access token.",
        )

    try:
        user_id = UUID(payload["sub"])
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Malformed token subject.",
        ) from exc

    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User no longer exists.",
        )
    return user


async def get_owned_project(
    project_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> Project:
    result = await db.execute(
        select(Project).where(Project.id == project_id, Project.user_id == current_user.id)
    )
    project = result.scalar_one_or_none()
    if project is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Project not found.",
        )
    return project


async def get_project_by_api_key(
    raw_api_key: str | None = Depends(api_key_header),
    db: AsyncSession = Depends(get_db),
) -> ProjectAuthContext:
    if not raw_api_key or not raw_api_key.startswith("tp_live_"):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or malformed X-API-Key header.",
        )

    key_hash = hash_api_key(raw_api_key.strip())
    cache_key = api_key_cache_key(key_hash)
    redis = get_redis()

    cached = await redis.get(cache_key)
    if cached:
        data = json.loads(cached)
        return ProjectAuthContext(
            project_id=UUID(data["project_id"]),
            name=data["name"],
            rate_limit_rpm=int(data["rate_limit_rpm"]),
        )

    result = await db.execute(select(Project).where(Project.api_key_hash == key_hash))
    project = result.scalar_one_or_none()
    if project is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid API key.",
        )

    payload = {
        "project_id": str(project.id),
        "name": project.name,
        "rate_limit_rpm": project.rate_limit_rpm,
    }
    await redis.set(cache_key, json.dumps(payload), ex=settings.API_KEY_CACHE_TTL_SEC)

    return ProjectAuthContext(
        project_id=project.id,
        name=project.name,
        rate_limit_rpm=project.rate_limit_rpm,
    )