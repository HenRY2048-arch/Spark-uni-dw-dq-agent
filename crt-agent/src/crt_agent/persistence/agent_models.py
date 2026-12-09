"""CRT Agent-owned SQL tables for cases, runs, evidence and reports."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import JSON, Boolean, Date, DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .database import Base

JSONValue = JSON().with_variant(JSONB(), "postgresql")


def _now() -> datetime:
    return datetime.now(UTC)


class AgentCaseRecord(Base):
    """Persistent scope for one Agent analysis."""

    __tablename__ = "agent_case"

    case_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    trigger_type: Mapped[str] = mapped_column(String(64), index=True)
    target_dt: Mapped[date] = mapped_column(Date, index=True)
    gate_run_id: Mapped[str] = mapped_column(String(200), index=True)
    pipeline_run_id: Mapped[str | None] = mapped_column(String(200), index=True)
    airflow_dag_id: Mapped[str | None] = mapped_column(String(200))
    airflow_run_id: Mapped[str | None] = mapped_column(String(200))
    spark_application_ids: Mapped[list[str]] = mapped_column(JSONValue, default=list)
    generator_manifest_path: Mapped[str | None] = mapped_column(String(1000))
    include_airflow_task_logs: Mapped[bool] = mapped_column(Boolean, default=False)
    stream_windows: Mapped[list[dict[str, Any]]] = mapped_column(JSONValue, default=list)
    focus_finding_ids: Mapped[list[str]] = mapped_column(JSONValue, default=list)
    requested_by: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)

    runs: Mapped[list[AgentRunRecord]] = relationship(
        back_populates="case",
        cascade="all, delete-orphan",
    )


class AgentRunRecord(Base):
    """One resumable execution attempt for an AgentCase."""

    __tablename__ = "agent_run"

    run_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    case_id: Mapped[str] = mapped_column(
        ForeignKey("agent_case.case_id", ondelete="CASCADE"),
        index=True,
    )
    status: Mapped[str] = mapped_column(String(32), index=True)
    current_node: Mapped[str | None] = mapped_column(String(100))
    bundle_id: Mapped[str | None] = mapped_column(String(100), index=True)
    report_id: Mapped[str | None] = mapped_column(String(100), index=True)
    error_message: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_now,
        onupdate=_now,
    )

    case: Mapped[AgentCaseRecord] = relationship(back_populates="runs")


class AgentEvidenceIndexRecord(Base):
    """Index of immutable EvidenceItems stored in the object store."""

    __tablename__ = "agent_evidence_index"

    bundle_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    evidence_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    case_id: Mapped[str] = mapped_column(
        ForeignKey("agent_case.case_id", ondelete="CASCADE"),
        index=True,
    )
    collection_id: Mapped[str] = mapped_column(String(100), index=True)
    evidence_type: Mapped[str] = mapped_column(String(32), index=True)
    subtype: Mapped[str] = mapped_column(String(100), index=True)
    authority: Mapped[str] = mapped_column(String(64), index=True)
    source_system: Mapped[str] = mapped_column(String(100), index=True)
    source_key: Mapped[str] = mapped_column(String(1000))
    artifact_ref: Mapped[str] = mapped_column(String(1000))
    contract_hash: Mapped[str | None] = mapped_column(String(200))
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    collected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ProbeExecutionRecord(Base):
    """Audit record for one pre-registered read-only Probe execution."""

    __tablename__ = "agent_probe_execution"

    execution_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    case_id: Mapped[str] = mapped_column(
        ForeignKey("agent_case.case_id", ondelete="CASCADE"),
        index=True,
    )
    run_id: Mapped[str | None] = mapped_column(
        ForeignKey("agent_run.run_id", ondelete="SET NULL"),
        index=True,
    )
    probe_id: Mapped[str] = mapped_column(String(100), index=True)
    gate_id: Mapped[str | None] = mapped_column(String(32), index=True)
    status: Mapped[str] = mapped_column(String(32), index=True)
    statement: Mapped[str | None] = mapped_column(Text)
    parameters: Mapped[dict[str, Any]] = mapped_column(JSONValue, default=dict)
    max_rows: Mapped[int | None] = mapped_column(Integer)
    row_count: Mapped[int | None] = mapped_column(Integer)
    raw_ref: Mapped[str | None] = mapped_column(String(1000))
    stats: Mapped[dict[str, Any]] = mapped_column(JSONValue, default=dict)
    error_message: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class AgentReportIndexRecord(Base):
    """Index of rendered reports stored in SeaweedFS."""

    __tablename__ = "agent_report_index"

    report_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    case_id: Mapped[str] = mapped_column(
        ForeignKey("agent_case.case_id", ondelete="CASCADE"),
        index=True,
    )
    run_id: Mapped[str] = mapped_column(
        ForeignKey("agent_run.run_id", ondelete="CASCADE"),
        index=True,
    )
    bundle_id: Mapped[str] = mapped_column(String(100), index=True)
    report_type: Mapped[str] = mapped_column(String(32), index=True)
    authority: Mapped[str] = mapped_column(String(64), index=True)
    schema_version: Mapped[str] = mapped_column(String(64))
    contract_hash: Mapped[str | None] = mapped_column(String(200))
    json_ref: Mapped[str] = mapped_column(String(1000))
    markdown_ref: Mapped[str] = mapped_column(String(1000))
    evidence_refs: Mapped[list[str]] = mapped_column(JSONValue, default=list)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    indexed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
