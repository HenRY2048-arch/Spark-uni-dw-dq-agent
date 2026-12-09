"""Add Agent Case runtime correlation context.

Revision ID: 20261209_0004
Revises: 20261202_0003
Create Date: 2026-12-09
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20261209_0004"
down_revision: str | None = "20261202_0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "agent_case",
        sa.Column(
            "spark_application_ids",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
    )
    op.add_column(
        "agent_case",
        sa.Column("generator_manifest_path", sa.String(length=1000), nullable=True),
    )
    op.add_column(
        "agent_case",
        sa.Column(
            "include_airflow_task_logs",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
    )
    op.add_column(
        "agent_case",
        sa.Column(
            "stream_windows",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
    )


def downgrade() -> None:
    op.drop_column("agent_case", "stream_windows")
    op.drop_column("agent_case", "include_airflow_task_logs")
    op.drop_column("agent_case", "generator_manifest_path")
    op.drop_column("agent_case", "spark_application_ids")
