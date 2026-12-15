import asyncio
import json
import logging
import os
import signal
import socket
import time
from collections import defaultdict
from datetime import datetime, timezone
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import ResponseError
from sqlalchemy import case, func, literal, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import AsyncSessionLocal, check_db_health, engine
from app.models.incident import Incident
from app.models.project import Project
from app.models.telemetry import TelemetryEvent
from app.redis_client import check_redis_health, close_redis, init_redis
from app.services.alerter import evaluate_project_alerts
from app.services.fingerprint import compute_incident_signature, is_incident_event

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("tracepulse.worker")

StreamEntry = tuple[str, dict[str, str]]
_background_tasks: set[asyncio.Task] = set()


def _consumer_name() -> str:
    return f"{socket.gethostname()}-{os.getpid()}"


def _parse_timestamp(raw_ts: str | None) -> datetime:
    if not raw_ts:
        return datetime.now(timezone.utc)
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    idx = (len(sorted_vals) - 1) * pct
    low = int(idx)
    high = min(low + 1, len(sorted_vals) - 1)
    frac = idx - low
    return round(sorted_vals[low] + (sorted_vals[high] - sorted_vals[low]) * frac, 2)


async def ensure_consumer_group(redis: Redis) -> None:
    try:
        await redis.xgroup_create(
            name=settings.STREAM_NAME,
            groupname=settings.CONSUMER_GROUP,
            id="0",
            mkstream=True,
        )
        logger.info(
            "Created Redis consumer group '%s' on stream '%s'",
            settings.CONSUMER_GROUP,
            settings.STREAM_NAME,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _schedule_alert_evaluation(redis: Redis, project_id: UUID) -> None:
    async def _runner() -> None:
        try:
            await evaluate_project_alerts(redis, project_id)
        except Exception:
            logger.exception("Alert evaluation failed for project %s", project_id)

    task = asyncio.create_task(_runner())
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


async def on_batch_flushed(
    redis: Redis,
    event_rows: list[dict],
    incident_summaries_by_project: dict[UUID, list[dict]],
) -> None:
    rows_by_project: dict[UUID, list[dict]] = defaultdict(list)
    for row in event_rows:
        rows_by_project[row["project_id"]].append(row)

    now_iso = datetime.now(timezone.utc).isoformat()

    for project_id, rows in rows_by_project.items():
        latencies = sorted(float(r["latency_ms"]) for r in rows)
        error_count = sum(1 for r in rows if int(r["status_code"]) >= 500)
        req_count = len(rows)

        recent_events = [
            {
                "service_name": r["service_name"],
                "method": r["method"],
                "endpoint": r["endpoint"],
                "status_code": r["status_code"],
                "latency_ms": round(float(r["latency_ms"]), 2),
                "level": r["level"],
                "error_type": r["error_type"],
                "message": r["message"][:240],
                "created_at": r["created_at"].isoformat(),
            }
            for r in rows[-10:]
        ]

        frame = {
            "type": "telemetry_batch",
            "project_id": str(project_id),
            "timestamp": now_iso,
            "batch": {
                "requests": req_count,
                "errors": error_count,
                "error_rate_pct": round((error_count / req_count) * 100.0, 2) if req_count else 0.0,
                "p50_ms": _percentile(latencies, 0.50),
                "p95_ms": _percentile(latencies, 0.95),
                "p99_ms": _percentile(latencies, 0.99),
            },
            "incidents_touched": incident_summaries_by_project.get(project_id, []),
            "recent_events": recent_events,
        }

        try:
            await redis.publish(f"telemetry:{project_id}", json.dumps(frame))
        except Exception:
            logger.exception("Failed publishing telemetry_batch frame for project %s", project_id)

        _schedule_alert_evaluation(redis, project_id)


async def flush_batch(
    redis: Redis,
    session: AsyncSession,
    entries: list[StreamEntry],
) -> tuple[int, int]:
    """
    Persist a batch of Redis Stream entries in a single PostgreSQL transaction,
    then XACK all processed stream IDs strictly after commit succeeds.
    Returns (events_inserted, incidents_upserted).
    """
    if not entries:
        return 0, 0

    all_stream_ids: list[str] = []
    parsed_items: list[tuple[UUID, dict, datetime]] = []

    for stream_id, fields in entries:
        all_stream_ids.append(stream_id)
        try:
            project_id = UUID(fields["project_id"])
            payload = json.loads(fields["payload"])
            if not isinstance(payload, dict):
                raise ValueError("Payload is not a JSON object")
            event_ts = _parse_timestamp(payload.get("timestamp"))
            parsed_items.append((project_id, payload, event_ts))
        except Exception as exc:
            logger.warning("Skipping malformed stream entry %s: %s", stream_id, exc)

    if not parsed_items:
        await redis.xack(settings.STREAM_NAME, settings.CONSUMER_GROUP, *all_stream_ids)
        return 0, 0

    candidate_project_ids = {pid for pid, _, _ in parsed_items}
    existing_rows = await session.execute(
        select(Project.id).where(Project.id.in_(candidate_project_ids))
    )
    valid_project_ids = set(existing_rows.scalars().all())

    valid_items = [item for item in parsed_items if item[0] in valid_project_ids]
    if not valid_items:
        await redis.xack(settings.STREAM_NAME, settings.CONSUMER_GROUP, *all_stream_ids)
        return 0, 0

    incident_agg: dict[tuple[UUID, str], dict] = {}
    event_fingerprints: list[str | None] = []

    for project_id, payload, event_ts in valid_items:
        if is_incident_event(payload):
            sig = compute_incident_signature(str(project_id), payload)
            key = (project_id, sig.fingerprint)
            event_fingerprints.append(sig.fingerprint)

            if key not in incident_agg:
                incident_agg[key] = {
                    "project_id": project_id,
                    "fingerprint": sig.fingerprint,
                    "title": sig.title,
                    "error_type": sig.error_type,
                    "endpoint": str(payload.get("endpoint") or "/")[:255],
                    "status": "open",
                    "occurrence_count": 1,
                    "first_seen_at": event_ts,
                    "last_seen_at": event_ts,
                }
            else:
                agg = incident_agg[key]
                agg["occurrence_count"] += 1
                if event_ts < agg["first_seen_at"]:
                    agg["first_seen_at"] = event_ts
                if event_ts > agg["last_seen_at"]:
                    agg["last_seen_at"] = event_ts
        else:
            event_fingerprints.append(None)

    incident_id_map: dict[tuple[UUID, str], UUID] = {}
    incident_summaries_by_project: dict[UUID, list[dict]] = defaultdict(list)

    if incident_agg:
        incident_values = list(incident_agg.values())
        upsert_stmt = pg_insert(Incident).values(incident_values)
        upsert_stmt = upsert_stmt.on_conflict_do_update(
            constraint="uq_incidents_project_fingerprint",
            set_={
                "occurrence_count": Incident.occurrence_count + upsert_stmt.excluded.occurrence_count,
                "first_seen_at": func.least(Incident.first_seen_at, upsert_stmt.excluded.first_seen_at),
                "last_seen_at": func.greatest(Incident.last_seen_at, upsert_stmt.excluded.last_seen_at),
                "title": upsert_stmt.excluded.title,
                "status": case(
                    (Incident.status == "resolved", literal("open")),
                    else_=Incident.status,
                ),
            },
        ).returning(
            Incident.id,
            Incident.project_id,
            Incident.fingerprint,
            Incident.error_type,
            Incident.endpoint,
            Incident.status,
            Incident.occurrence_count,
        )

        result = await session.execute(upsert_stmt)
        for inc_id, proj_id, fp, err_type, ep, inc_status, occ_count in result.all():
            incident_id_map[(proj_id, fp)] = inc_id
            incident_summaries_by_project[proj_id].append(
                {
                    "id": str(inc_id),
                    "error_type": err_type,
                    "endpoint": ep,
                    "status": inc_status,
                    "occurrence_count": int(occ_count),
                }
            )

    event_rows: list[dict] = []
    for (project_id, payload, event_ts), fp in zip(valid_items, event_fingerprints, strict=True):
        incident_id = incident_id_map.get((project_id, fp)) if fp else None
        event_rows.append(
            {
                "project_id": project_id,
                "incident_id": incident_id,
                "service_name": str(payload.get("service_name") or "unknown")[:100],
                "environment": str(payload.get("environment") or "production")[:40],
                "method": str(payload.get("method") or "GET")[:10],
                "endpoint": str(payload.get("endpoint") or "/")[:255],
                "status_code": int(payload.get("status_code", 200)),
                "latency_ms": float(payload.get("latency_ms", 0.0)),
                "level": str(payload.get("level") or "INFO")[:10],
                "error_type": (str(payload["error_type"])[:120] if payload.get("error_type") else None),
                "message": str(payload.get("message") or ""),
                "stack_trace": payload.get("stack_trace"),
                "metadata": payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {},
                "created_at": event_ts,
            }
        )

    await session.execute(pg_insert(TelemetryEvent.__table__).values(event_rows))
    await session.commit()

    # Acknowledge strictly AFTER PostgreSQL commit succeeds
    await redis.xack(settings.STREAM_NAME, settings.CONSUMER_GROUP, *all_stream_ids)

    await on_batch_flushed(redis, event_rows, incident_summaries_by_project)

    logger.info(
        "Flushed batch | events=%d | incidents_upserted=%d | stream_acked=%d",
        len(event_rows),
        len(incident_id_map),
        len(all_stream_ids),
    )
    return len(event_rows), len(incident_id_map)


async def reclaim_pending_entries(
    redis: Redis,
    consumer_name: str,
    min_idle_ms: int | None = None,
) -> int:
    idle_ms = settings.WORKER_CLAIM_IDLE_MS if min_idle_ms is None else min_idle_ms
    total_reclaimed = 0
    next_start_id = "0-0"

    while True:
        try:
            next_start_id, claimed, _ = await redis.xautoclaim(
                name=settings.STREAM_NAME,
                groupname=settings.CONSUMER_GROUP,
                consumername=consumer_name,
                min_idle_time=idle_ms,
                start_id=next_start_id,
                count=settings.WORKER_BATCH_SIZE,
            )
        except ResponseError as exc:
            logger.warning("XAUTOCLAIM skipped: %s", exc)
            break

        if not claimed:
            break

        logger.warning("Reclaimed %d pending stream entries via XAUTOCLAIM", len(claimed))
        async with AsyncSessionLocal() as session:
            try:
                events_count, _ = await flush_batch(redis, session, claimed)
                total_reclaimed += events_count
            except Exception:
                await session.rollback()
                logger.exception("Failed flushing reclaimed entries; will retry later.")
                break

        if next_start_id == "0-0":
            break

    return total_reclaimed


async def run_worker(stop_event: asyncio.Event | None = None) -> None:
    redis = await init_redis()
    await ensure_consumer_group(redis)

    consumer = _consumer_name()
    db_ok, db_err = await check_db_health()
    redis_info = await check_redis_health()

    logger.info(
        "Worker booted | consumer=%s | postgres=%s | redis=%s | stream_length=%s | pending=%s",
        consumer,
        "up" if db_ok else f"down ({db_err})",
        redis_info.get("status"),
        redis_info.get("stream_length", 0),
        redis_info.get("pending_entries", 0),
    )

    event = stop_event or asyncio.Event()
    buffer: list[StreamEntry] = []
    batch_started_at: float | None = None

    await reclaim_pending_entries(redis, consumer)
    last_claim_at = time.monotonic()

    try:
        while not event.is_set():
            now = time.monotonic()

            if now - last_claim_at >= settings.WORKER_CLAIM_INTERVAL_SEC:
                await reclaim_pending_entries(redis, consumer)
                last_claim_at = time.monotonic()

            remaining_capacity = max(settings.WORKER_BATCH_SIZE - len(buffer), 1)
            if buffer and batch_started_at is not None:
                elapsed = now - batch_started_at
                remaining_ms = int(max((settings.WORKER_FLUSH_INTERVAL_SEC - elapsed) * 1000, 50))
                block_ms = min(remaining_ms, settings.WORKER_BLOCK_MS)
            else:
                block_ms = settings.WORKER_BLOCK_MS

            try:
                response = await redis.xreadgroup(
                    groupname=settings.CONSUMER_GROUP,
                    consumername=consumer,
                    streams={settings.STREAM_NAME: ">"},
                    count=remaining_capacity,
                    block=block_ms,
                )
            except ResponseError as exc:
                if "NOGROUP" in str(exc):
                    await ensure_consumer_group(redis)
                    continue
                logger.exception("Redis XREADGROUP error")
                await asyncio.sleep(2.0)
                continue
            except Exception:
                logger.exception("Unexpected error reading from Redis Stream")
                await asyncio.sleep(2.0)
                continue

            if response:
                for _, entries in response:
                    if entries:
                        if not buffer:
                            batch_started_at = time.monotonic()
                        buffer.extend(entries)

            should_flush = False
            if len(buffer) >= settings.WORKER_BATCH_SIZE:
                should_flush = True
            elif buffer and batch_started_at is not None:
                if (time.monotonic() - batch_started_at) >= settings.WORKER_FLUSH_INTERVAL_SEC:
                    should_flush = True

            if should_flush:
                async with AsyncSessionLocal() as session:
                    try:
                        await flush_batch(redis, session, buffer)
                        buffer.clear()
                        batch_started_at = None
                    except Exception:
                        await session.rollback()
                        logger.exception(
                            "PostgreSQL flush failed for %d buffered entries; keeping in PEL for retry",
                            len(buffer),
                        )
                        buffer.clear()
                        batch_started_at = None
                        await asyncio.sleep(2.0)

    except asyncio.CancelledError:
        logger.info("Worker task cancelled; flushing %d remaining entries...", len(buffer))
        if buffer:
            async with AsyncSessionLocal() as session:
                try:
                    await flush_batch(redis, session, buffer)
                except Exception:
                    await session.rollback()
                    logger.exception("Final shutdown flush failed; entries remain safely in PEL.")
        if _background_tasks:
            await asyncio.gather(*_background_tasks, return_exceptions=True)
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
        if _background_tasks:
            await asyncio.gather(*_background_tasks, return_exceptions=True)
        await close_redis()
        await engine.dispose()
        logger.info("Worker shutdown complete.")


if __name__ == "__main__":
    asyncio.run(_standalone_main())