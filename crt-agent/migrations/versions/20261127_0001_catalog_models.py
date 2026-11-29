"""创建 Catalog 元数据表

Revision ID: 20261127_0001
Revises: 无
创建日期: 2026-11-27
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20261127_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "catalog_dataset",
        sa.Column("dataset_id", sa.String(length=200), nullable=False),
        sa.Column("canonical_name", sa.String(length=200), nullable=False),
        sa.Column("layer", sa.String(length=32), nullable=False),
        sa.Column("lake_path", sa.String(length=1000), nullable=False),
        sa.Column("trino_name", sa.String(length=500), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("dataset_id"),
        sa.UniqueConstraint("canonical_name"),
        sa.UniqueConstraint("lake_path"),
        sa.UniqueConstraint("trino_name"),
    )
    op.create_index("ix_catalog_dataset_canonical_name", "catalog_dataset", ["canonical_name"])
    op.create_index("ix_catalog_dataset_layer", "catalog_dataset", ["layer"])

    op.create_table(
        "catalog_dataset_alias",
        sa.Column("alias", sa.String(length=500), nullable=False),
        sa.Column("dataset_id", sa.String(length=200), nullable=False),
        sa.ForeignKeyConstraint(["dataset_id"], ["catalog_dataset.dataset_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("alias"),
    )
    op.create_index("ix_catalog_dataset_alias_dataset_id", "catalog_dataset_alias", ["dataset_id"])

    op.create_table(
        "catalog_gate_definition",
        sa.Column("gate_id", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("current_version", sa.String(length=64), nullable=False),
        sa.PrimaryKeyConstraint("gate_id"),
    )

    op.create_table(
        "catalog_skill",
        sa.Column("skill_name", sa.String(length=200), nullable=False),
        sa.Column("current_version", sa.String(length=64), nullable=False),
        sa.PrimaryKeyConstraint("skill_name"),
    )

    op.create_table(
        "catalog_gate_version",
        sa.Column("version_id", sa.String(length=300), nullable=False),
        sa.Column("gate_id", sa.String(length=32), nullable=False),
        sa.Column("version", sa.String(length=64), nullable=False),
        sa.Column("meaning", sa.Text(), nullable=False),
        sa.Column("algorithm", sa.Text(), nullable=False),
        sa.Column("status_semantics", postgresql.JSONB(), nullable=False),
        sa.Column("known_limitations", postgresql.JSONB(), nullable=False),
        sa.Column("required_evidence", postgresql.JSONB(), nullable=False),
        sa.Column("allowed_probe_ids", postgresql.JSONB(), nullable=False),
        sa.Column("forbidden_inferences", postgresql.JSONB(), nullable=False),
        sa.Column("active", sa.Boolean(), nullable=False),
        sa.ForeignKeyConstraint(
            ["gate_id"], ["catalog_gate_definition.gate_id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("version_id"),
        sa.UniqueConstraint("gate_id", "version", name="uq_gate_version"),
    )
    op.create_index("ix_catalog_gate_version_gate_id", "catalog_gate_version", ["gate_id"])
    op.create_index("ix_catalog_gate_version_active", "catalog_gate_version", ["active"])

    op.create_table(
        "catalog_skill_version",
        sa.Column("version_id", sa.String(length=300), nullable=False),
        sa.Column("skill_name", sa.String(length=200), nullable=False),
        sa.Column("version", sa.String(length=64), nullable=False),
        sa.Column("path", sa.String(length=1000), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.ForeignKeyConstraint(["skill_name"], ["catalog_skill.skill_name"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("version_id"),
        sa.UniqueConstraint("skill_name", "version", name="uq_skill_version"),
    )
    op.create_index("ix_catalog_skill_version_skill_name", "catalog_skill_version", ["skill_name"])

    op.create_table(
        "catalog_gate_dataset",
        sa.Column("version_id", sa.String(length=300), nullable=False),
        sa.Column("dataset_id", sa.String(length=200), nullable=False),
        sa.Column("role", sa.String(length=16), nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.ForeignKeyConstraint(["dataset_id"], ["catalog_dataset.dataset_id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["version_id"], ["catalog_gate_version.version_id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("version_id", "dataset_id", "role"),
    )

    op.create_table(
        "catalog_gate_skill",
        sa.Column("version_id", sa.String(length=300), nullable=False),
        sa.Column("skill_version_id", sa.String(length=300), nullable=False),
        sa.ForeignKeyConstraint(
            ["skill_version_id"],
            ["catalog_skill_version.version_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["version_id"], ["catalog_gate_version.version_id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("version_id", "skill_version_id"),
    )

    op.create_table(
        "catalog_lineage_edge",
        sa.Column("edge_id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("from_dataset_id", sa.String(length=200), nullable=False),
        sa.Column("to_dataset_id", sa.String(length=200), nullable=False),
        sa.Column("kind", sa.String(length=16), nullable=False),
        sa.Column("basis", sa.String(length=64), nullable=False),
        sa.Column("producer", sa.String(length=200), nullable=True),
        sa.Column("observed_at", sa.String(length=64), nullable=True),
        sa.Column("source_ref", sa.String(length=1000), nullable=True),
        sa.ForeignKeyConstraint(
            ["from_dataset_id"], ["catalog_dataset.dataset_id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["to_dataset_id"], ["catalog_dataset.dataset_id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("edge_id"),
    )
    op.create_index(
        "ix_catalog_lineage_edge_from_dataset_id", "catalog_lineage_edge", ["from_dataset_id"]
    )
    op.create_index(
        "ix_catalog_lineage_edge_to_dataset_id", "catalog_lineage_edge", ["to_dataset_id"]
    )
    op.create_index("ix_catalog_lineage_edge_kind", "catalog_lineage_edge", ["kind"])


def downgrade() -> None:
    op.drop_index("ix_catalog_lineage_edge_kind", table_name="catalog_lineage_edge")
    op.drop_index("ix_catalog_lineage_edge_to_dataset_id", table_name="catalog_lineage_edge")
    op.drop_index("ix_catalog_lineage_edge_from_dataset_id", table_name="catalog_lineage_edge")
    op.drop_table("catalog_lineage_edge")
    op.drop_table("catalog_gate_skill")
    op.drop_table("catalog_gate_dataset")
    op.drop_index("ix_catalog_skill_version_skill_name", table_name="catalog_skill_version")
    op.drop_table("catalog_skill_version")
    op.drop_index("ix_catalog_gate_version_active", table_name="catalog_gate_version")
    op.drop_index("ix_catalog_gate_version_gate_id", table_name="catalog_gate_version")
    op.drop_table("catalog_gate_version")
    op.drop_table("catalog_skill")
    op.drop_table("catalog_gate_definition")
    op.drop_index("ix_catalog_dataset_alias_dataset_id", table_name="catalog_dataset_alias")
    op.drop_table("catalog_dataset_alias")
    op.drop_index("ix_catalog_dataset_layer", table_name="catalog_dataset")
    op.drop_index("ix_catalog_dataset_canonical_name", table_name="catalog_dataset")
    op.drop_table("catalog_dataset")
