import uuid

import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.database import engine
from app.main import app
from app.redis_client import close_redis, init_redis


@pytest_asyncio.fixture(scope="function")
async def redis_client():
    client = await init_redis()
    yield client
    await close_redis()


@pytest_asyncio.fixture(scope="function")
async def client(redis_client):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
    await engine.dispose()


@pytest_asyncio.fixture(scope="function")
async def auth_headers(client: AsyncClient) -> dict[str, str]:
    email = f"test_{uuid.uuid4().hex[:10]}@tracepulse.dev"
    resp = await client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": "TestPassword123!", "full_name": "Pytest User"},
    )
    assert resp.status_code == 201, resp.text
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


@pytest_asyncio.fixture(scope="function")
async def test_project(client: AsyncClient, auth_headers: dict[str, str]) -> dict:
    resp = await client.post(
        "/api/v1/projects",
        headers=auth_headers,
        json={"name": f"Proj-{uuid.uuid4().hex[:6]}", "rate_limit_rpm": 50},
    )
    assert resp.status_code == 201, resp.text
    return resp.json()