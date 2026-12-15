import asyncio
import contextlib
from contextlib import asynccontextmanager

from fastapi import FastAPI, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api.alerts import router as alerts_router
from app.api.analytics import router as analytics_router
from app.api.auth import router as auth_router
from app.api.ingest import router as ingest_router
from app.api.projects import router as projects_router
from app.api.ws import router as ws_router
from app.api.ws import ws_manager
from app.config import settings
from app.database import check_db_health, engine
from app.redis_client import check_redis_health, close_redis, init_redis
from app.worker import run_worker


@asynccontextmanager
async def lifespan(_: FastAPI):
    await init_redis()
    worker_task: asyncio.Task | None = None
    stop_event = asyncio.Event()

    if settings.RUN_EMBEDDED_WORKER:
        worker_task = asyncio.create_task(run_worker(stop_event))

    try:
        yield
    finally:
        await ws_manager.shutdown()
        if worker_task is not None:
            stop_event.set()
            worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker_task
        await close_redis()
        await engine.dispose()


app = FastAPI(
    title=settings.APP_NAME,
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["X-RateLimit-Limit", "X-RateLimit-Remaining", "Retry-After"],
)

app.include_router(auth_router)
app.include_router(projects_router)
app.include_router(ingest_router)
app.include_router(analytics_router)
app.include_router(alerts_router)
app.include_router(ws_router)


@app.get("/", tags=["system"])
async def root() -> dict:
    return {
        "service": settings.APP_NAME,
        "environment": settings.ENVIRONMENT,
        "docs": "/docs",
        "health": "/health",
    }


@app.get("/health", tags=["system"])
async def health() -> JSONResponse:
    db_ok, db_error = await check_db_health()
    redis_info = await check_redis_health()

    postgres_payload = {"status": "up"} if db_ok else {"status": "down", "error": db_error}
    overall_healthy = db_ok and redis_info.get("status") == "up"

    payload = {
        "status": "healthy" if overall_healthy else "degraded",
        "postgres": postgres_payload,
        "redis": redis_info,
    }
    return JSONResponse(
        content=payload,
        status_code=status.HTTP_200_OK if overall_healthy else status.HTTP_503_SERVICE_UNAVAILABLE,
    )