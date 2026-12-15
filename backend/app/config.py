from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    APP_NAME: str = "TracePulse"
    ENVIRONMENT: str = "development"

    DATABASE_URL: str = "postgresql+asyncpg://tracepulse:tracepulse_dev@postgres:5432/tracepulse"
    REDIS_URL: str = "redis://redis:6379/0"

    JWT_SECRET_KEY: str = "change-this-to-a-long-random-hex-secret-in-production"
    JWT_ALGORITHM: str = "HS256"
    JWT_EXPIRE_MINUTES: int = 1440

    CORS_ORIGINS: str = "http://localhost:5500,http://127.0.0.1:5500,http://localhost:3000"

    STREAM_NAME: str = "tracepulse:ingest"
    STREAM_MAXLEN: int = 50000
    CONSUMER_GROUP: str = "tracepulse_workers"
    WORKER_BATCH_SIZE: int = 200
    WORKER_FLUSH_INTERVAL_SEC: float = 1.5
    WORKER_BLOCK_MS: int = 5000
    WORKER_CLAIM_IDLE_MS: int = 30000
    WORKER_CLAIM_INTERVAL_SEC: float = 30.0
    RUN_EMBEDDED_WORKER: bool = False

    RATE_LIMIT_WINDOW_MS: int = 60000
    API_KEY_CACHE_TTL_SEC: int = 300
    MAX_INGEST_BODY_BYTES: int = 524288  # 512 KB

    @property
    def async_database_url(self) -> str:
        url = self.DATABASE_URL.strip()
        if url.startswith("postgres://"):
            return url.replace("postgres://", "postgresql+asyncpg://", 1)
        if url.startswith("postgresql://") and "+asyncpg" not in url:
            return url.replace("postgresql://", "postgresql+asyncpg://", 1)
        return url

    @property
    def cors_origins_list(self) -> list[str]:
        return [origin.strip() for origin in self.CORS_ORIGINS.split(",") if origin.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()