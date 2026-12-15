import asyncio
import random
import re
import time
from datetime import UTC, datetime, timedelta

import asyncpg
from sqlalchemy import select

from app.config import settings
from app.database import AsyncSessionLocal
from app.models.project import Project
from app.models.user import User

TOTAL_ROWS = 100_000
TARGET_TERM = "PaymentGatewayTimeout"


def _raw_asyncpg_dsn() -> str:
    return settings.async_database_url.replace("postgresql+asyncpg://", "postgresql://", 1)


def _extract_exec_ms(plan_lines: list[str]) -> float:
    for line in reversed(plan_lines):
        m = re.search(r"Execution Time:\s+([0-9.]+)\s+ms", line)
        if m:
            return float(m.group(1))
    return 0.0


async def main() -> None:
    async with AsyncSessionLocal() as session:
        proj = (
            await session.execute(
                select(Project).join(User).where(User.email == "demo@tracepulse.dev").limit(1)
            )
        ).scalar_one_or_none()
        if proj is None:
            proj = (await session.execute(select(Project).limit(1))).scalar_one_or_none()
        if proj is None:
            raise RuntimeError("No project found. Sign in via Demo Workspace or create a project first.")
        project_id = proj.id
        project_name = proj.name

    print(f"Seeding {TOTAL_ROWS:,} rows into project '{project_name}' ({project_id})...")

    routes = [
        ("orders-api", "GET", "/api/v1/orders", 200, "INFO", None, "Fetched paginated orders list"),
        ("orders-api", "POST", "/api/v1/checkout", 201, "INFO", None, "Checkout completed successfully"),
        ("payments-api", "POST", "/api/v1/charges", 200, "INFO", None, "Stripe card authorization succeeded"),
        ("auth-service", "POST", "/api/v1/token", 200, "INFO", None, "Issued short-lived JWT access token"),
        ("inventory-api", "GET", "/api/v1/stock", 200, "INFO", None, "Checked warehouse SKU availability"),
        ("orders-api", "GET", "/api/v1/orders/missing", 404, "WARN", None, "Requested order ID not found"),
    ]

    now = datetime.now(UTC)
    records = []
    for i in range(TOTAL_ROWS):
        ts = now - timedelta(seconds=random.randint(0, 86400))
        if i % 250 == 0:
            records.append(
                (
                    project_id,
                    "orders-api",
                    "production",
                    "POST",
                    "/api/v1/checkout",
                    500,
                    round(random.uniform(680.0, 1500.0), 2),
                    "ERROR",
                    TARGET_TERM,
                    f"Order {100000 + i} failed: PaymentGatewayTimeout upstream Stripe timeout",
                    ts,
                )
            )
        else:
            svc, method, ep, code, level, err_type, msg = routes[i % len(routes)]
            records.append(
                (
                    project_id,
                    svc,
                    "production",
                    method,
                    ep,
                    code,
                    round(random.uniform(12.0, 220.0), 2),
                    level,
                    err_type,
                    f"{msg} (req={i})",
                    ts,
                )
            )

    conn = await asyncpg.connect(_raw_asyncpg_dsn())
    try:
        t0 = time.perf_counter()
        await conn.copy_records_to_table(
            "telemetry_events",
            records=records,
            columns=[
                "project_id",
                "service_name",
                "environment",
                "method",
                "endpoint",
                "status_code",
                "latency_ms",
                "level",
                "error_type",
                "message",
                "created_at",
            ],
        )
        seed_sec = time.perf_counter() - t0
        print(f"Inserted {TOTAL_ROWS:,} rows via COPY in {seed_sec:.2f}s. Running ANALYZE...")
        await conn.execute("ANALYZE telemetry_events;")

        total_count = await conn.fetchval("SELECT COUNT(*) FROM telemetry_events;")

        ilike_plan = [
            r["QUERY PLAN"]
            for r in await conn.fetch(
                """
                EXPLAIN ANALYZE
                SELECT id, endpoint, message
                FROM telemetry_events
                WHERE project_id = $1
                  AND (message ILIKE $2 OR error_type ILIKE $2 OR endpoint ILIKE $2)
                ORDER BY created_at DESC, id DESC
                LIMIT 50
                """,
                project_id,
                f"%{TARGET_TERM}%",
            )
        ]

        gin_plan = [
            r["QUERY PLAN"]
            for r in await conn.fetch(
                """
                EXPLAIN ANALYZE
                SELECT id, endpoint, message
                FROM telemetry_events
                WHERE project_id = $1
                  AND search_vector @@ plainto_tsquery('english', $2)
                ORDER BY created_at DESC, id DESC
                LIMIT 50
                """,
                project_id,
                TARGET_TERM,
            )
        ]

        ilike_ms = _extract_exec_ms(ilike_plan)
        gin_ms = _extract_exec_ms(gin_plan)
        speedup = (ilike_ms / gin_ms) if gin_ms > 0 else 0.0

        print("\n=== BENCHMARK RESULTS (PostgreSQL EXPLAIN ANALYZE) ===")
        print(f"Total rows in telemetry_events : {total_count:,}")
        print(f"ILIKE Sequential Scan          : {ilike_ms:.2f} ms")
        print(f"GIN tsvector Index Scan        : {gin_ms:.2f} ms")
        print(f"Speedup                        : {speedup:.1f}x faster")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())