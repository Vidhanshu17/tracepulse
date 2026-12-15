from fastapi import APIRouter, Depends, HTTPException, Request, Response, status

from app.api.deps import ProjectAuthContext, get_project_by_api_key
from app.config import settings
from app.redis_client import get_redis
from app.schemas.ingest import IngestAcceptedResponse, IngestBatchRequest
from app.services.ingestion import ingest_to_stream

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
    rate_result, stream_ids = await ingest_to_stream(
        redis=redis,
        project_id=project.project_id,
        rate_limit_rpm=project.rate_limit_rpm,
        events=payload.events,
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

    response.headers["X-RateLimit-Limit"] = str(rate_result.limit)
    response.headers["X-RateLimit-Remaining"] = str(rate_result.remaining)

    return IngestAcceptedResponse(
        status="accepted",
        accepted=len(stream_ids),
        stream_ids=stream_ids,
        rate_limit_limit=rate_result.limit,
        rate_limit_remaining=rate_result.remaining,
    )