# TracePulse

Real-time API observability, async log ingestion, deterministic incident fingerprinting, and cooldown-guarded webhook alerting built with FastAPI, PostgreSQL 17, Redis Streams, and a zero-build Vanilla JS/Tailwind/Chart.js console.

## Architecture Overview

Clients / Simulators
       |
       v
POST /api/v1/ingest  --> Redis Lua Sliding-Window Rate Limiter (EVALSHA)
       |                     +-- 429 + Retry-After on quota breach
       v
Redis Streams (XADD, MAXLEN ~ 50k)
       |
       v
Async Batch Worker (XREADGROUP, 200 rows / 1.5s flush)
       +--> PostgreSQL 17: bulk INSERT telemetry_events (GIN tsvector + partial indexes)
       +--> PostgreSQL 17: ON CONFLICT DO UPDATE incidents (auto-reopen on regression)
       +--> Redis Pub/Sub (telemetry:{project_id}) --> WS /ws/projects/{id}
       +--> Alerter: Redis SET NX EX cooldown + HMAC-SHA256 webhook + retries

## Tech Stack

- Backend: Python 3.12, FastAPI, Uvicorn, Pydantic V2, httpx, uv
- Database: PostgreSQL 17, SQLAlchemy 2 (Async), asyncpg, Alembic
- Streaming and Quotas: Redis 7 (Streams, Lua scripts, Pub/Sub) via redis.asyncio
- Auth and Security: PyJWT, Argon2 (pwdlib), SHA-256 API keys, HMAC-SHA256 webhooks
- Frontend: Plain HTML5, Vanilla JS (ES Modules), Tailwind CSS v4 (CDN), Chart.js (CDN), Native WebSockets
- Testing and CI: pytest, pytest-asyncio, Locust, Ruff, GitHub Actions

## Verified Benchmarks

- Bulk seed (asyncpg COPY): 100,000 rows in 4.95s
- Total telemetry_events rows: 200,429
- ILIKE scan: 20.01 ms
- GIN tsvector index scan: 7.15 ms (2.8x faster)

## Local Development

1. Copy `.env.example` to `.env` and run `docker compose up --build -d`.
2. Run `docker compose exec api alembic upgrade head`.
3. Verify `Invoke-RestMethod -Uri "http://localhost:8000/health"`.
4. Serve `frontend` on port 5500: `python -m http.server 5500 -b 127.0.0.1 --directory frontend`.

## Deployment Targets

- PostgreSQL: Supabase
- Redis: Upstash (`rediss://`, with `RUN_EMBEDDED_WORKER=true` on single-instance free hosts)
- API + Worker: Render (Docker)
- Frontend: Vercel (static root `frontend/`, no build step)

## Live Deployment

- Frontend Console (Vercel): https://tracepulse-frontend.vercel.app
- Backend API Docs (Render): https://tracepulse-830u.onrender.com/docs
- Health Check: https://tracepulse-830u.onrender.com/health
