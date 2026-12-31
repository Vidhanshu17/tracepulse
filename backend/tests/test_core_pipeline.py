import json
import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import select

from app.config import settings
from app.database import AsyncSessionLocal
from app.models.incident import Incident
from app.services.alerter import alert_cooldown_key, compute_hmac_signature
from app.services.fingerprint import compute_incident_signature, normalize_text
from app.services.rate_limiter import check_rate_limit
from app.worker import ensure_consumer_group, flush_batch, reclaim_pending_entries


@pytest.mark.asyncio
async def test_health_endpoint(client: AsyncClient):
    resp = await client.get("/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "healthy"
    assert data["postgres"]["status"] == "up"
    assert data["redis"]["status"] == "up"


@pytest.mark.asyncio
async def test_auth_login_and_me(client: AsyncClient):
    email = f"login_{uuid.uuid4().hex[:8]}@tracepulse.dev"
    reg = await client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": "StrongPassword123!"},
    )
    assert reg.status_code == 201

    login = await client.post(
        "/api/v1/auth/login",
        json={"email": email, "password": "StrongPassword123!"},
    )
    assert login.status_code == 200
    token = login.json()["access_token"]

    me = await client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me.status_code == 200
    assert me.json()["email"] == email


@pytest.mark.asyncio
async def test_project_key_rotation_invalidates_old_key(
    client: AsyncClient, auth_headers: dict[str, str], test_project: dict
):
    old_key = test_project["api_key"]
    pid = test_project["id"]

    # Warm the Redis API key cache
    ok_resp = await client.post(
        "/api/v1/ingest",
        headers={"X-API-Key": old_key},
        json={
            "service_name": "auth-test",
            "method": "GET",
            "endpoint": "/ping",
            "status_code": 200,
            "latency_ms": 10.0,
        },
    )
    assert ok_resp.status_code == 202

    # Rotate key
    rot = await client.post(f"/api/v1/projects/{pid}/rotate-key", headers=auth_headers)
    assert rot.status_code == 200
    new_key = rot.json()["api_key"]
    assert new_key != old_key

    # Old key must immediately fail with 401
    old_fail = await client.post(
        "/api/v1/ingest",
        headers={"X-API-Key": old_key},
        json={
            "service_name": "auth-test",
            "method": "GET",
            "endpoint": "/ping",
            "status_code": 200,
            "latency_ms": 10.0,
        },
    )
    assert old_fail.status_code == 401

    # New key must succeed
    new_ok = await client.post(
        "/api/v1/ingest",
        headers={"X-API-Key": new_key},
        json={
            "service_name": "auth-test",
            "method": "GET",
            "endpoint": "/ping",
            "status_code": 200,
            "latency_ms": 10.0,
        },
    )
    assert new_ok.status_code == 202


@pytest.mark.asyncio
async def test_lua_sliding_window_rate_limiter_enforces_exact_quota(redis_client):
    fake_pid = str(uuid.uuid4())
    r1 = await check_rate_limit(redis_client, fake_pid, limit=5, batch_size=3, window_ms=60000)
    assert r1.allowed is True
    assert r1.remaining == 2

    r2 = await check_rate_limit(redis_client, fake_pid, limit=5, batch_size=2, window_ms=60000)
    assert r2.allowed is True
    assert r2.remaining == 0

    r3 = await check_rate_limit(redis_client, fake_pid, limit=5, batch_size=1, window_ms=60000)
    assert r3.allowed is False
    assert r3.retry_after_sec >= 1


@pytest.mark.asyncio
async def test_ingest_returns_429_when_quota_exceeded(client: AsyncClient, auth_headers: dict):
    proj = (
        await client.post(
            "/api/v1/projects",
            headers=auth_headers,
            json={"name": "Low Quota Proj", "rate_limit_rpm": 10},
        )
    ).json()
    headers = {"X-API-Key": proj["api_key"]}

    batch10 = {
        "events": [
            {
                "service_name": "quota-svc",
                "method": "GET",
                "endpoint": "/items",
                "status_code": 200,
                "latency_ms": 15.0,
            }
            for _ in range(10)
        ]
    }
    res1 = await client.post("/api/v1/ingest", headers=headers, json=batch10)
    assert res1.status_code == 202
    assert res1.headers["x-ratelimit-remaining"] == "0"

    res2 = await client.post(
        "/api/v1/ingest",
        headers=headers,
        json={
            "service_name": "quota-svc",
            "method": "GET",
            "endpoint": "/items",
            "status_code": 200,
            "latency_ms": 15.0,
        },
    )
    assert res2.status_code == 429
    assert int(res2.headers["retry-after"]) >= 1


def test_fingerprint_normalizes_volatile_tokens():
    msg1 = "Order 84920 failed for user 550e8400-e29b-41d4-a716-446655440000 at 0x7f8a1b2c"
    msg2 = "Order 10293 failed for user 123e4567-e89b-12d3-a456-426614174000 at 0x9a1c4d00"
    assert normalize_text(msg1) == normalize_text(msg2)

    pid = str(uuid.uuid4())
    ev1 = {"endpoint": "/checkout", "status_code": 500, "error_type": "TimeoutError", "message": msg1}
    ev2 = {"endpoint": "/checkout", "status_code": 500, "error_type": "TimeoutError", "message": msg2}
    assert compute_incident_signature(pid, ev1).fingerprint == compute_incident_signature(pid, ev2).fingerprint


@pytest.mark.asyncio
async def test_worker_flush_deduplicates_and_reopens_resolved_incident(
    client: AsyncClient, auth_headers: dict, test_project: dict, redis_client
):
    pid = test_project["id"]
    await ensure_consumer_group(redis_client)

    entries = []
    for i in range(4):
        payload = {
            "service_name": "billing-api",
            "method": "POST",
            "endpoint": "/api/v1/charge",
            "status_code": 500,
            "latency_ms": 500.0 + i,
            "level": "ERROR",
            "error_type": "StripeTimeout",
            "message": f"Charge {1000 + i} failed for {uuid.uuid4()}",
        }
        sid = await redis_client.xadd(
            settings.STREAM_NAME,
            {"project_id": pid, "payload": json.dumps(payload)},
        )
        entries.append((sid, {"project_id": pid, "payload": json.dumps(payload)}))

    async with AsyncSessionLocal() as session:
        ev_count, inc_count = await flush_batch(redis_client, session, entries)
        assert ev_count == 4
        assert inc_count == 1

    # Verify incident exists with count=4 and resolve it
    incidents = (await client.get(f"/api/v1/projects/{pid}/incidents", headers=auth_headers)).json()
    assert len(incidents) == 1
    assert incidents[0]["occurrence_count"] == 4
    inc_id = incidents[0]["id"]

    patched = await client.patch(
        f"/api/v1/incidents/{inc_id}",
        headers=auth_headers,
        json={"status": "resolved"},
    )
    assert patched.status_code == 200
    assert patched.json()["status"] == "resolved"

    # Flush 1 more matching crash -> must automatically reopen to "open" with count=5
    sid2 = await redis_client.xadd(
        settings.STREAM_NAME,
        {
            "project_id": pid,
            "payload": json.dumps(
                {
                    "service_name": "billing-api",
                    "method": "POST",
                    "endpoint": "/api/v1/charge",
                    "status_code": 500,
                    "latency_ms": 620.0,
                    "level": "ERROR",
                    "error_type": "StripeTimeout",
                    "message": f"Charge 9999 failed for {uuid.uuid4()}",
                }
            ),
        },
    )
    async with AsyncSessionLocal() as session:
        await flush_batch(
            redis_client,
            session,
            [
                (
                    sid2,
                    {
                        "project_id": pid,
                        "payload": json.dumps(
                            {
                                "service_name": "billing-api",
                                "method": "POST",
                                "endpoint": "/api/v1/charge",
                                "status_code": 500,
                                "latency_ms": 620.0,
                                "level": "ERROR",
                                "error_type": "StripeTimeout",
                                "message": f"Charge 9999 failed for {uuid.uuid4()}",
                            }
                        ),
                    },
                )
            ],
        )

    async with AsyncSessionLocal() as session:
        inc = (await session.execute(select(Incident).where(Incident.id == uuid.UUID(inc_id)))).scalar_one()
        assert inc.status == "open"
        assert inc.occurrence_count == 5


@pytest.mark.asyncio
async def test_gin_search_and_keyset_pagination_zero_overlap(
    client: AsyncClient, auth_headers: dict, test_project: dict, redis_client
):
    pid = test_project["id"]
    await ensure_consumer_group(redis_client)

    entries = []
    for i in range(6):
        payload = {
            "service_name": "search-api",
            "method": "GET",
            "endpoint": "/api/v1/inventory/reserve",
            "status_code": 200,
            "latency_ms": 30.0 + i,
            "level": "INFO",
            "message": f"Reserved warehouse item {i}",
        }
        sid = await redis_client.xadd(
            settings.STREAM_NAME,
            {"project_id": pid, "payload": json.dumps(payload)},
        )
        entries.append((sid, {"project_id": pid, "payload": json.dumps(payload)}))

    async with AsyncSessionLocal() as session:
        await flush_batch(redis_client, session, entries)

    p1 = (
        await client.get(f"/api/v1/projects/{pid}/logs?q=inventory&limit=3", headers=auth_headers)
    ).json()
    assert len(p1["items"]) == 3
    assert p1["has_more"] is True
    assert p1["next_cursor"] is not None

    p2 = (
        await client.get(
            f"/api/v1/projects/{pid}/logs?q=inventory&limit=3&cursor={p1['next_cursor']}",
            headers=auth_headers,
        )
    ).json()
    assert len(p2["items"]) == 3

    ids1 = {item["id"] for item in p1["items"]}
    ids2 = {item["id"] for item in p2["items"]}
    assert ids1.isdisjoint(ids2)


@pytest.mark.asyncio
async def test_xautoclaim_reclaims_unacked_entries(test_project: dict, redis_client):
    pid = test_project["id"]
    await ensure_consumer_group(redis_client)

    payload = {
        "service_name": "recovery-api",
        "method": "GET",
        "endpoint": "/api/v1/recover",
        "status_code": 200,
        "latency_ms": 22.0,
        "level": "INFO",
        "message": "Simulated worker crash entry",
    }
    await redis_client.xadd(
        settings.STREAM_NAME,
        {"project_id": pid, "payload": json.dumps(payload)},
    )

    # Read with a "dead" consumer and intentionally DO NOT XACK
    await redis_client.xreadgroup(
        groupname=settings.CONSUMER_GROUP,
        consumername="crashed-consumer-1",
        streams={settings.STREAM_NAME: ">"},
        count=10,
    )

    reclaimed = await reclaim_pending_entries(
        redis_client, consumer_name="healthy-consumer-2", min_idle_ms=0
    )
    assert reclaimed >= 1


def test_hmac_webhook_signature_is_deterministic():
    body = b'{"event":"alert.triggered","value":12}'
    sig1 = compute_hmac_signature("whsec_test_12345", body)
    sig2 = compute_hmac_signature("whsec_test_12345", body)
    assert sig1 == sig2
    assert sig1.startswith("sha256=")
    assert len(sig1) == 71


@pytest.mark.asyncio
async def test_alert_rule_test_webhook_delivers_without_cooldown(
    client: AsyncClient,
    auth_headers: dict[str, str],
    test_project: dict,
    redis_client,
    monkeypatch,
):
    pid = test_project["id"]
    create_resp = await client.post(
        f"/api/v1/projects/{pid}/alerts",
        headers=auth_headers,
        json={
            "name": "High 5xx Spike",
            "metric": "error_count",
            "threshold": 5,
            "window_seconds": 120,
            "cooldown_seconds": 300,
            "webhook_url": "https://example.com/webhook",
        },
    )
    assert create_resp.status_code == 201, create_resp.text
    rule = create_resp.json()
    rule_id = rule["id"]

    captured: dict = {}

    async def fake_deliver_webhook(url: str, secret: str, payload: dict, event_name: str = "alert.triggered"):
        captured["url"] = url
        captured["secret"] = secret
        captured["payload"] = payload
        captured["event_name"] = event_name
        return 200, None, 1

    monkeypatch.setattr("app.api.alerts.deliver_webhook", fake_deliver_webhook)

    test_resp = await client.post(f"/api/v1/alerts/{rule_id}/test", headers=auth_headers)
    assert test_resp.status_code == 200, test_resp.text
    data = test_resp.json()
    assert data["rule_id"] == rule_id
    assert data["http_status"] == 200
    assert data["error_message"] is None
    assert data["attempt_count"] == 1

    assert captured["url"] == "https://example.com/webhook"
    assert captured["secret"] == rule["webhook_secret"]
    assert captured["event_name"] == "alert.test"
    assert captured["payload"]["is_test"] is True

    # Test deliveries must not consume the alert cooldown lock
    assert await redis_client.get(alert_cooldown_key(rule_id)) is None

    # Test delivery is recorded in the delivery audit log
    deliveries_resp = await client.get(
        f"/api/v1/projects/{pid}/alerts/deliveries",
        headers=auth_headers,
    )
    assert deliveries_resp.status_code == 200
    deliveries = deliveries_resp.json()
    assert any(d["id"] == data["delivery_id"] and d["payload"].get("is_test") is True for d in deliveries)

    missing_resp = await client.post(f"/api/v1/alerts/{uuid.uuid4()}/test", headers=auth_headers)
    assert missing_resp.status_code == 404