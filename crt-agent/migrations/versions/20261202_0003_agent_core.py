"""Create Agent case, run, evidence, Probe and report index tables.

Revision ID: 20261202_0003
Revises: 20261202_0002
Create Date: 2026-12-02
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20261202_0003"
down_revision: str | None = "20261202_0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "agent_case",
        sa.Column("case_id", sa.String(length=100), nullable=False),
        sa.Column("trigger_type", sa.String(length=64), nullable=False),
        sa.Column("target_dt", sa.Date(), nullable=False),
        sa.Column("gate_run_id", sa.String(length=200), nullable=False),
        sa.Column("pipeline_run_id", sa.String(length=200), nullable=True),
        sa.Column("airflow_dag_id", sa.String(length=200), nullable=True),
        sa.Column("airflow_run_id", sa.String(length=200), nullable=True),
        sa.Column("focus_finding_ids", postgresql.JSONB(), nullable=False),
        sa.Column("requested_by", sa.String(length=200), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("case_id"),
    )
    op.create_index("ix_agent_case_trigger_type", "agent_case", ["trigger_type"])
    op.create_index("ix_agent_case_target_dt", "agent_case", ["target_dt"])
    op.create_index("ix_agent_case_gate_run_id", "agent_case", ["gate_run_id"])
    op.create_index("ix_agent_case_pipeline_run_id", "agent_case", ["pipeline_run_id"])

    op.create_table(
        "agent_run",
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("case_id", sa.String(length=100), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("current_node", sa.String(length=100), nullable=True),
        sa.Column("bundle_id", sa.String(length=100), nullable=True),
        sa.Column("report_id", sa.String(length=100), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["case_id"], ["agent_case.case_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("run_id"),
    )
    op.create_index("ix_agent_run_case_id", "agent_run", ["case_id"])
    op.create_index("ix_agent_run_status", "agent_run", ["status"])
    op.create_index("ix_agent_run_bundle_id", "agent_run", ["bundle_id"])
    op.create_index("ix_agent_run_report_id", "agent_run", ["report_id"])

    op.create_table(
        "agent_evidence_index",
        sa.Column("bundle_id", sa.String(length=100), nullable=False),
        sa.Column("evidence_id", sa.String(length=100), nullable=False),
        sa.Column("case_id", sa.String(length=100), nullable=False),
        sa.Column("collection_id", sa.String(length=100), nullable=False),
        sa.Column("evidence_type", sa.String(length=32), nullable=False),
        sa.Column("subtype", sa.String(length=100), nullable=False),
        sa.Column("authority", sa.String(length=64), nullable=False),
        sa.Column("source_system", sa.String(length=100), nullable=False),
        sa.Column("source_key", sa.String(length=1000), nullable=False),
        sa.Column("artifact_ref", sa.String(length=1000), nullable=False),
        sa.Column("contract_hash", sa.String(length=200), nullable=True),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("collected_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["case_id"], ["agent_case.case_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("bundle_id", "evidence_id"),
    )
    op.create_index("ix_agent_evidence_index_case_id", "agent_evidence_index", ["case_id"])
    op.create_index(
        "ix_agent_evidence_index_collection_id",
        "agent_evidence_index",
        ["collection_id"],
    )
    op.create_index(
        "ix_agent_evidence_index_evidence_type",
        "agent_evidence_index",
        ["evidence_type"],
    )
    op.create_index("ix_agent_evidence_index_subtype", "agent_evidence_index", ["subtype"])
    op.create_index("ix_agent_evidence_index_authority", "agent_evidence_index", ["authority"])
    op.create_index(
        "ix_agent_evidence_index_source_system",
        "agent_evidence_index",
        ["source_system"],
    )

    op.create_table(
        "agent_probe_execution",
        sa.Column("execution_id", sa.String(length=100), nullable=False),
        sa.Column("case_id", sa.String(length=100), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=True),
        sa.Column("probe_id", sa.String(length=100), nullable=False),
        sa.Column("gate_id", sa.String(length=32), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("statement", sa.Text(), nullable=True),
        sa.Column("parameters", postgresql.JSONB(), nullable=False),
        sa.Column("max_rows", sa.Integer(), nullable=True),
        sa.Column("row_count", sa.Integer(), nullable=True),
        sa.Column("raw_ref", sa.String(length=1000), nullable=True),
        sa.Column("stats", postgresql.JSONB(), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["case_id"], ["agent_case.case_id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["run_id"], ["agent_run.run_id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("execution_id"),
    )
    op.create_index(
        "ix_agent_probe_execution_case_id",
        "agent_probe_execution",
        ["case_id"],
    )
    op.create_index(
        "ix_agent_probe_execution_run_id",
        "agent_probe_execution",
        ["run_id"],
    )
    op.create_index(
        "ix_agent_probe_execution_probe_id",
        "agent_probe_execution",
        ["probe_id"],
    )
    op.create_index(
        "ix_agent_probe_execution_gate_id",
        "agent_probe_execution",
        ["gate_id"],
    )
    op.create_index(
        "ix_agent_probe_execution_status",
        "agent_probe_execution",
        ["status"],
    )

    op.create_table(
        "agent_report_index",
        sa.Column("report_id", sa.String(length=100), nullable=False),
        sa.Column("case_id", sa.String(length=100), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("bundle_id", sa.String(length=100), nullable=False),
        sa.Column("report_type", sa.String(length=32), nullable=False),
        sa.Column("authority", sa.String(length=64), nullable=False),
        sa.Column("schema_version", sa.String(length=64), nullable=False),
        sa.Column("contract_hash", sa.String(length=200), nullable=True),
        sa.Column("json_ref", sa.String(length=1000), nullable=False),
        sa.Column("markdown_ref", sa.String(length=1000), nullable=False),
        sa.Column("evidence_refs", postgresql.JSONB(), nullable=False),
        sa.Column("generated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("indexed_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["case_id"], ["agent_case.case_id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["run_id"], ["agent_run.run_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("report_id"),
    )
    op.create_index("ix_agent_report_index_case_id", "agent_report_index", ["case_id"])
    op.create_index("ix_agent_report_index_run_id", "agent_report_index", ["run_id"])
    op.create_index("ix_agent_report_index_bundle_id", "agent_report_index", ["bundle_id"])
    op.create_index(
        "ix_agent_report_index_report_type",
        "agent_report_index",
        ["report_type"],
    )
    op.create_index(
        "ix_agent_report_index_authority",
        "agent_report_index",
        ["authority"],
    )


def downgrade() -> None:
    op.drop_index("ix_agent_report_index_authority", table_name="agent_report_index")
    op.drop_index("ix_agent_report_index_report_type", table_name="agent_report_index")
    op.drop_index("ix_agent_report_index_bundle_id", table_name="agent_report_index")
    op.drop_index("ix_agent_report_index_run_id", table_name="agent_report_index")
    op.drop_index("ix_agent_report_index_case_id", table_name="agent_report_index")
    op.drop_table("agent_report_index")

    op.drop_index("ix_agent_probe_execution_status", table_name="agent_probe_execution")
    op.drop_index("ix_agent_probe_execution_gate_id", table_name="agent_probe_execution")
    op.drop_index("ix_agent_probe_execution_probe_id", table_name="agent_probe_execution")
    op.drop_index("ix_agent_probe_execution_run_id", table_name="agent_probe_execution")
    op.drop_index("ix_agent_probe_execution_case_id", table_name="agent_probe_execution")
    op.drop_table("agent_probe_execution")

    op.drop_index(
        "ix_agent_evidence_index_source_system",
        table_name="agent_evidence_index",
    )
    op.drop_index("ix_agent_evidence_index_authority", table_name="agent_evidence_index")
    op.drop_index("ix_agent_evidence_index_subtype", table_name="agent_evidence_index")
    op.drop_index(
        "ix_agent_evidence_index_evidence_type",
        table_name="agent_evidence_index",
    )
    op.drop_index(
        "ix_agent_evidence_index_collection_id",
        table_name="agent_evidence_index",
    )
    op.drop_index("ix_agent_evidence_index_case_id", table_name="agent_evidence_index")
    op.drop_table("agent_evidence_index")

    op.drop_index("ix_agent_run_report_id", table_name="agent_run")
    op.drop_index("ix_agent_run_bundle_id", table_name="agent_run")
    op.drop_index("ix_agent_run_status", table_name="agent_run")
    op.drop_index("ix_agent_run_case_id", table_name="agent_run")
    op.drop_table("agent_run")

    op.drop_index("ix_agent_case_pipeline_run_id", table_name="agent_case")
    op.drop_index("ix_agent_case_gate_run_id", table_name="agent_case")
    op.drop_index("ix_agent_case_target_dt", table_name="agent_case")
    op.drop_index("ix_agent_case_trigger_type", table_name="agent_case")
    op.drop_table("agent_case")
