import math
import time
import uuid
from dataclasses import dataclass

from redis.asyncio import Redis

SLIDING_WINDOW_LUA = """
-- KEYS[1]: rate_limit:{project_id}
-- ARGV[1]: now_ms
-- ARGV[2]: window_ms
-- ARGV[3]: limit
-- ARGV[4]: batch_size
-- ARGV[5]: req_prefix
local now = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local batch_size = tonumber(ARGV[4])
local window_start = now - window_ms

redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", window_start)
local current = tonumber(redis.call("ZCARD", KEYS[1]))

if current + batch_size > limit then
    local oldest = redis.call("ZRANGE", KEYS[1], 0, 0, "WITHSCORES")
    local retry_ms = window_ms
    if oldest[2] then
        retry_ms = math.max(tonumber(oldest[2]) + window_ms - now, 1000)
    end
    return {0, math.max(limit - current, 0), retry_ms}
end

for i = 1, batch_size do
    redis.call("ZADD", KEYS[1], now, ARGV[5] .. ":" .. i)
end
redis.call("PEXPIRE", KEYS[1], window_ms)
return {1, limit - current - batch_size, 0}
"""


@dataclass(slots=True)
class RateLimitResult:
    allowed: bool
    limit: int
    remaining: int
    retry_after_sec: int


async def check_rate_limit(
    redis: Redis,
    project_id: str,
    limit: int,
    batch_size: int = 1,
    window_ms: int = 60000,
) -> RateLimitResult:
    script = redis.register_script(SLIDING_WINDOW_LUA)
    now_ms = int(time.time() * 1000)
    req_prefix = uuid.uuid4().hex[:12]
    key = f"rate_limit:{project_id}"

    raw = await script(
        keys=[key],
        args=[now_ms, window_ms, limit, batch_size, req_prefix],
    )

    allowed = bool(int(raw[0]))
    remaining = max(int(raw[1]), 0)
    retry_ms = int(raw[2])
    retry_after_sec = max(math.ceil(retry_ms / 1000), 1) if not allowed else 0

    return RateLimitResult(
        allowed=allowed,
        limit=limit,
        remaining=remaining,
        retry_after_sec=retry_after_sec,
    )