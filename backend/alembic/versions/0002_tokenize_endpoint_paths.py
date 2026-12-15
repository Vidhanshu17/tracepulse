"""tokenize endpoint paths and service names in search_vector

Revision ID: 0002_tokenize_endpoint_paths
Revises: 0001_initial_schema
Create Date: 2026-12-15 00:10:00.000000
"""
from typing import Sequence, Union

from alembic import op

revision: str = "0002_tokenize_endpoint_paths"
down_revision: Union[str, None] = "0001_initial_schema"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_telemetry_search_gin")
    op.drop_column("telemetry_events", "search_vector")
    op.execute(
        """
        ALTER TABLE telemetry_events
        ADD COLUMN search_vector tsvector
        GENERATED ALWAYS AS (
            setweight(to_tsvector('english', translate(coalesce(error_type, ''), '/_.-', '    ')), 'A') ||
            setweight(to_tsvector('english', translate(coalesce(endpoint, '') || ' ' || coalesce(service_name, ''), '/_.-', '    ')), 'B') ||
            setweight(to_tsvector('english', coalesce(message, '')), 'C')
        ) STORED
        """
    )
    op.execute(
        "CREATE INDEX idx_telemetry_search_gin ON telemetry_events USING GIN (search_vector)"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_telemetry_search_gin")
    op.drop_column("telemetry_events", "search_vector")
    op.execute(
        """
        ALTER TABLE telemetry_events
        ADD COLUMN search_vector tsvector
        GENERATED ALWAYS AS (
            setweight(to_tsvector('english', coalesce(error_type, '')), 'A') ||
            setweight(to_tsvector('english', coalesce(endpoint, '') || ' ' || coalesce(service_name, '')), 'B') ||
            setweight(to_tsvector('english', coalesce(message, '')), 'C')
        ) STORED
        """
    )
    op.execute(
        "CREATE INDEX idx_telemetry_search_gin ON telemetry_events USING GIN (search_vector)"
    )