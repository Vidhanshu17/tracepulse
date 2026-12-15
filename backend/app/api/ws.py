import asyncio
import contextlib
import json
import logging
from datetime import datetime, timezone
from uuid import UUID

from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect
from sqlalchemy import select

from app.database import AsyncSessionLocal
from app.models.project import Project
from app.redis_client import get_redis
from app.services.security import decode_access_token

logger = logging.getLogger("tracepulse.ws")

router = APIRouter(tags=["websocket"])


def telemetry_channel(project_id: UUID | str) -> str:
    return f"telemetry:{project_id}"


class ProjectPubSubManager:
    def __init__(self) -> None:
        self._connections: dict[str, set[WebSocket]] = {}
        self._listener_tasks: dict[str, asyncio.Task] = {}
        self._lock = asyncio.Lock()

    async def connect(self, project_id: str, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self._lock:
            sockets = self._connections.setdefault(project_id, set())
            sockets.add(websocket)
            if project_id not in self._listener_tasks or self._listener_tasks[project_id].done():
                self._listener_tasks[project_id] = asyncio.create_task(
                    self._redis_listener(project_id)
                )

    async def disconnect(self, project_id: str, websocket: WebSocket) -> None:
        task_to_cancel: asyncio.Task | None = None
        async with self._lock:
            sockets = self._connections.get(project_id)
            if sockets:
                sockets.discard(websocket)
                if not sockets:
                    self._connections.pop(project_id, None)
                    task_to_cancel = self._listener_tasks.pop(project_id, None)

        if task_to_cancel is not None:
            task_to_cancel.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task_to_cancel

    async def broadcast(self, project_id: str, message_text: str) -> None:
        async with self._lock:
            targets = list(self._connections.get(project_id, set()))

        dead_sockets: list[WebSocket] = []
        for ws in targets:
            try:
                await ws.send_text(message_text)
            except Exception:
                dead_sockets.append(ws)

        for ws in dead_sockets:
            await self.disconnect(project_id, ws)

    async def _redis_listener(self, project_id: str) -> None:
        channel = telemetry_channel(project_id)
        redis = get_redis()
        pubsub = redis.pubsub()

        try:
            await pubsub.subscribe(channel)
            logger.info("Subscribed WebSocket fan-out to Redis channel '%s'", channel)
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message and message.get("type") == "message":
                    data = message.get("data")
                    if isinstance(data, bytes):
                        data = data.decode("utf-8", errors="replace")
                    if isinstance(data, str):
                        await self.broadcast(project_id, data)
                else:
                    await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Redis Pub/Sub listener error for channel '%s'", channel)
        finally:
            with contextlib.suppress(Exception):
                await pubsub.unsubscribe(channel)
                await pubsub.aclose()
            logger.info("Unsubscribed Redis channel '%s'", channel)

    async def shutdown(self) -> None:
        async with self._lock:
            tasks = list(self._listener_tasks.values())
            self._listener_tasks.clear()
            self._connections.clear()

        for task in tasks:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


ws_manager = ProjectPubSubManager()


@router.websocket("/ws/projects/{project_id}")
async def project_telemetry_ws(
    websocket: WebSocket,
    project_id: UUID,
    token: str | None = Query(default=None),
) -> None:
    raw_token = token
    if not raw_token:
        auth_header = websocket.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            raw_token = auth_header[7:].strip()

    if not raw_token:
        await websocket.close(code=1008, reason="Missing authentication token.")
        return

    payload = decode_access_token(raw_token)
    if payload is None or "sub" not in payload:
        await websocket.close(code=1008, reason="Invalid or expired token.")
        return

    try:
        user_id = UUID(payload["sub"])
    except ValueError:
        await websocket.close(code=1008, reason="Malformed token subject.")
        return

    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(Project.id).where(Project.id == project_id, Project.user_id == user_id)
        )
        if result.scalar_one_or_none() is None:
            await websocket.close(code=1008, reason="Project not found or unauthorized.")
            return

    project_id_str = str(project_id)
    await ws_manager.connect(project_id_str, websocket)

    try:
        await websocket.send_text(
            json.dumps(
                {
                    "type": "connected",
                    "project_id": project_id_str,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            )
        )

        while True:
            incoming = await websocket.receive_text()
            if incoming.strip().lower() == "ping":
                await websocket.send_text(
                    json.dumps(
                        {
                            "type": "pong",
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                        }
                    )
                )
    except WebSocketDisconnect:
        pass
    finally:
        await ws_manager.disconnect(project_id_str, websocket)