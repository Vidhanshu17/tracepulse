import json
from uuid import UUID

from redis.asyncio import Redis

from app.config import settings
from app.schemas.ingest import TelemetryEventIn
from app.services.rate_limiter import RateLimitResult, check_rate_limit


async def ingest_to_stream(
    redis: Redis,
    project_id: UUID,
    rate_limit_rpm: int,
    events: list[TelemetryEventIn],
) -> tuple[RateLimitResult, list[str]]:
    project_id_str = str(project_id)
    rate_result = await check_rate_limit(
        redis=redis,
        project_id=project_id_str,
        limit=rate_limit_rpm,
        batch_size=len(events),
        window_ms=settings.RATE_LIMIT_WINDOW_MS,
    )

    if not rate_result.allowed:
        return rate_result, []

    async with redis.pipeline(transaction=False) as pipe:
        for event in events:
            event_json = json.dumps(event.model_dump(mode="json"))
            pipe.xadd(
                settings.STREAM_NAME,
                {"project_id": project_id_str, "payload": event_json},
                maxlen=settings.STREAM_MAXLEN,
                approximate=True,
            )
        raw_ids = await pipe.execute()

    return rate_result, [str(sid) for sid in raw_ids]