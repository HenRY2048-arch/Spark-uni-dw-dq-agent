"""Create versioned Gate semantic catalog tables.

Revision ID: 20261202_0002
Revises: 20261127_0001
Create Date: 2026-12-02
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20261202_0002"
down_revision: str | None = "20261127_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # The first Catalog revision mixed meaning into physical Gate metadata.
    # Keep old values during the transition, but make them nullable because new
    # code no longer reads or writes these columns.
    for column in (
        "meaning",
        "status_semantics",
        "known_limitations",
        "required_evidence",
        "allowed_probe_ids",
        "forbidden_inferences",
    ):
        op.alter_column(
            "catalog_gate_version",
            column,
            existing_type=sa.Text() if column == "meaning" else postgresql.JSONB(),
            nullable=True,
        )

    op.create_table(
        "semantic_type",
        sa.Column("semantic_type_id", sa.String(length=100), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("current_version", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("semantic_type_id"),
    )

    op.create_table(
        "semantic_type_version",
        sa.Column("version_id", sa.String(length=200), nullable=False),
        sa.Column("semantic_type_id", sa.String(length=100), nullable=False),
        sa.Column("version", sa.String(length=64), nullable=False),
        sa.Column("slot_schema", postgresql.JSONB(), nullable=False),
        sa.Column("status_semantics", postgresql.JSONB(), nullable=False),
        sa.Column("known_limitations", postgresql.JSONB(), nullable=False),
        sa.Column("required_evidence", postgresql.JSONB(), nullable=False),
        sa.Column("allowed_probe_ids", postgresql.JSONB(), nullable=False),
        sa.Column("forbidden_inferences", postgresql.JSONB(), nullable=False),
        sa.Column("active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["semantic_type_id"],
            ["semantic_type.semantic_type_id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("version_id"),
        sa.UniqueConstraint(
            "semantic_type_id",
            "version",
            name="uq_semantic_type_version",
        ),
    )
    op.create_index(
        "ix_semantic_type_version_semantic_type_id",
        "semantic_type_version",
        ["semantic_type_id"],
    )
    op.create_index(
        "ix_semantic_type_version_active",
        "semantic_type_version",
        ["active"],
    )

    op.create_table(
        "gate_semantic_instance",
        sa.Column("instance_id", sa.String(length=300), nullable=False),
        sa.Column("gate_version_id", sa.String(length=300), nullable=False),
        sa.Column("semantic_type_version_id", sa.String(length=200), nullable=False),
        sa.Column("meaning", sa.Text(), nullable=False),
        sa.Column("slots", postgresql.JSONB(), nullable=False),
        sa.Column("specific_limitations", postgresql.JSONB(), nullable=False),
        sa.Column("active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["gate_version_id"],
            ["catalog_gate_version.version_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["semantic_type_version_id"],
            ["semantic_type_version.version_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("instance_id"),
        sa.UniqueConstraint("gate_version_id"),
    )
    op.create_index(
        "ix_gate_semantic_instance_semantic_type_version_id",
        "gate_semantic_instance",
        ["semantic_type_version_id"],
    )
    op.create_index(
        "ix_gate_semantic_instance_active",
        "gate_semantic_instance",
        ["active"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_gate_semantic_instance_active",
        table_name="gate_semantic_instance",
    )
    op.drop_index(
        "ix_gate_semantic_instance_semantic_type_version_id",
        table_name="gate_semantic_instance",
    )
    op.drop_table("gate_semantic_instance")

    op.drop_index(
        "ix_semantic_type_version_active",
        table_name="semantic_type_version",
    )
    op.drop_index(
        "ix_semantic_type_version_semantic_type_id",
        table_name="semantic_type_version",
    )
    op.drop_table("semantic_type_version")
    op.drop_table("semantic_type")

    op.execute(
        """
        UPDATE catalog_gate_version
        SET meaning = COALESCE(meaning, ''),
            status_semantics = COALESCE(status_semantics, '{}'::jsonb),
            known_limitations = COALESCE(known_limitations, '[]'::jsonb),
            required_evidence = COALESCE(required_evidence, '[]'::jsonb),
            allowed_probe_ids = COALESCE(allowed_probe_ids, '[]'::jsonb),
            forbidden_inferences = COALESCE(forbidden_inferences, '[]'::jsonb)
        """
    )
    op.alter_column(
        "catalog_gate_version",
        "meaning",
        existing_type=sa.Text(),
        nullable=False,
    )
    for column in (
        "status_semantics",
        "known_limitations",
        "required_evidence",
        "allowed_probe_ids",
        "forbidden_inferences",
    ):
        op.alter_column(
            "catalog_gate_version",
            column,
            existing_type=postgresql.JSONB(),
            nullable=False,
        )
