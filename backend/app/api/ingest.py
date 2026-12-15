import json

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status

from app.api.deps import ProjectAuthContext, get_project_by_api_key
from app.config import settings
from app.redis_client import get_redis
from app.schemas.ingest import IngestAcceptedResponse, IngestBatchRequest
from app.services.rate_limiter import check_rate_limit

router = APIRouter(prefix="/api/v1", tags=["ingestion"])


async def enforce_ingest_body_limit(request: Request) -> None:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > settings.MAX_INGEST_BODY_BYTES:
                raise HTTPException(
                    status_code=413,
                    detail=f"Payload exceeds maximum allowed size of {settings.MAX_INGEST_BODY_BYTES} bytes.",
                )
        except ValueError:
            pass

    body = await request.body()
    if len(body) > settings.MAX_INGEST_BODY_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"Payload exceeds maximum allowed size of {settings.MAX_INGEST_BODY_BYTES} bytes.",
        )


@router.post(
    "/ingest",
    response_model=IngestAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(enforce_ingest_body_limit)],
)
async def ingest_events(
    payload: IngestBatchRequest,
    response: Response,
    project: ProjectAuthContext = Depends(get_project_by_api_key),
) -> IngestAcceptedResponse:
    redis = get_redis()
    batch_size = len(payload.events)

    rate_result = await check_rate_limit(
        redis=redis,
        project_id=str(project.project_id),
        limit=project.rate_limit_rpm,
        batch_size=batch_size,
        window_ms=settings.RATE_LIMIT_WINDOW_MS,
    )

    if not rate_result.allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=(
                f"Rate limit exceeded ({rate_result.limit} events/min). "
                f"Retry after {rate_result.retry_after_sec}s."
            ),
            headers={
                "Retry-After": str(rate_result.retry_after_sec),
                "X-RateLimit-Limit": str(rate_result.limit),
                "X-RateLimit-Remaining": str(rate_result.remaining),
            },
        )

    project_id_str = str(project.project_id)
    async with redis.pipeline(transaction=False) as pipe:
        for event in payload.events:
            event_json = json.dumps(event.model_dump(mode="json"))
            pipe.xadd(
                settings.STREAM_NAME,
                {"project_id": project_id_str, "payload": event_json},
                maxlen=settings.STREAM_MAXLEN,
                approximate=True,
            )
        stream_ids = await pipe.execute()

    response.headers["X-RateLimit-Limit"] = str(rate_result.limit)
    response.headers["X-RateLimit-Remaining"] = str(rate_result.remaining)

    return IngestAcceptedResponse(
        status="accepted",
        accepted=len(stream_ids),
        stream_ids=[str(sid) for sid in stream_ids],
        rate_limit_limit=rate_result.limit,
        rate_limit_remaining=rate_result.remaining,
    )