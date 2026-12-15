from redis.asyncio import Redis
from app.config import settings

_redis_client: Redis | None = None


async def init_redis() -> Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = Redis.from_url(
            settings.REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=10,
            health_check_interval=30,
        )
    return _redis_client


async def close_redis() -> None:
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None


def get_redis() -> Redis:
    if _redis_client is None:
        raise RuntimeError("Redis client is not initialized.")
    return _redis_client


async def check_redis_health() -> dict:
    try:
        client = await init_redis()
        pong = await client.ping()
        stream_length = await client.xlen(settings.STREAM_NAME)
        return {
            "status": "up" if pong else "down",
            "stream": settings.STREAM_NAME,
            "stream_length": stream_length,
        }
    except Exception as exc:
        return {
            "status": "down",
            "error": str(exc),
        }