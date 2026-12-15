from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class ProjectCreateRequest(BaseModel):
    name: str = Field(min_length=2, max_length=120)
    rate_limit_rpm: int = Field(default=300, ge=10, le=100000)


class ProjectResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    slug: str
    api_key_prefix: str
    rate_limit_rpm: int
    open_incidents_count: int = 0
    created_at: datetime


class ProjectCreatedResponse(ProjectResponse):
    api_key: str


class RotateKeyResponse(BaseModel):
    project_id: UUID
    api_key: str
    api_key_prefix: str