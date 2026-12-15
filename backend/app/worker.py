import asyncio
import logging
import signal

from app.database import check_db_health, engine
from app.redis_client import check_redis_health, close_redis, init_redis

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("tracepulse.worker")


async def run_worker(stop_event: asyncio.Event | None = None) -> None:
    await init_redis()
    db_ok, db_err = await check_db_health()
    redis_info = await check_redis_health()

    logger.info(
        "Worker booted | postgres=%s | redis=%s | stream_length=%s",
        "up" if db_ok else f"down ({db_err})",
        redis_info.get("status"),
        redis_info.get("stream_length", 0),
    )

    event = stop_event or asyncio.Event()
    try:
        while not event.is_set():
            try:
                await asyncio.wait_for(event.wait(), timeout=30.0)
            except asyncio.TimeoutError:
                logger.debug("Worker heartbeat active (awaiting Section 4 stream loop).")
    except asyncio.CancelledError:
        logger.info("Worker task cancelled, shutting down cleanly.")
        raise


async def _standalone_main() -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await run_worker(stop_event)
    finally:
        await close_redis()
        await engine.dispose()
        logger.info("Worker shutdown complete.")


if __name__ == "__main__":
    asyncio.run(_standalone_main())