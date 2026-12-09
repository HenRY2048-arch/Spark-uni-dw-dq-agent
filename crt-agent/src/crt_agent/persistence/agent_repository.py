"""Persistence operations for Agent cases, runs, evidence and reports."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import delete, func, select
from sqlalchemy.orm import Session

from crt_agent.contracts.models import AgentCase, AgentRunReport
from crt_agent.evidence.models import EvidenceBundle
from crt_agent.providers.probe.models import ProbeResult

from .agent_models import (
    AgentCaseRecord,
    AgentEvidenceIndexRecord,
    AgentReportIndexRecord,
    AgentRunRecord,
    ProbeExecutionRecord,
)


class AgentCaseRepository:
    """Create and read persistent Agent cases."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def create(self, case: AgentCase) -> AgentCaseRecord:
        existing = self.get(case.case_id)
        if existing is not None:
            return existing
        record = AgentCaseRecord(
            case_id=case.case_id,
            trigger_type=case.trigger_type,
            target_dt=case.target_dt,
            gate_run_id=case.gate_run_id,
            pipeline_run_id=case.pipeline_run_id,
            airflow_dag_id=case.airflow_dag_id,
            airflow_run_id=case.airflow_run_id,
            spark_application_ids=list(case.spark_application_ids),
            generator_manifest_path=case.generator_manifest_path,
            include_airflow_task_logs=case.include_airflow_task_logs,
            stream_windows=[window.model_dump(mode="json") for window in case.stream_windows],
            focus_finding_ids=list(case.focus_finding_ids),
            requested_by=case.requested_by,
            created_at=case.created_at,
        )
        self._session.add(record)
        self._session.flush()
        return record

    def get(self, case_id: str) -> AgentCaseRecord | None:
        return self._session.get(AgentCaseRecord, case_id)

    def get_by_gate_run(self, gate_run_id: str) -> AgentCaseRecord | None:
        """Return the existing analysis scope for one Gate run."""

        return self._session.scalar(
            select(AgentCaseRecord)
            .where(AgentCaseRecord.gate_run_id == gate_run_id)
            .order_by(AgentCaseRecord.created_at.desc())
            .limit(1)
        )


class AgentRunRepository:
    """Create and update resumable run metadata."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def create(
        self,
        *,
        run_id: str,
        case_id: str,
        status: str = "pending",
    ) -> AgentRunRecord:
        existing = self.get(run_id)
        if existing is not None:
            return existing
        now = datetime.now(UTC)
        record = AgentRunRecord(
            run_id=run_id,
            case_id=case_id,
            status=status,
            created_at=now,
            updated_at=now,
        )
        self._session.add(record)
        self._session.flush()
        return record

    def get(self, run_id: str) -> AgentRunRecord | None:
        return self._session.get(AgentRunRecord, run_id)

    def update(
        self,
        run_id: str,
        *,
        status: str | None = None,
        current_node: str | None = None,
        bundle_id: str | None = None,
        report_id: str | None = None,
        error_message: str | None = None,
        finished: bool = False,
    ) -> AgentRunRecord:
        record = self._require(run_id)
        if status is not None:
            record.status = status
            if status == "running" and record.started_at is None:
                record.started_at = datetime.now(UTC)
        if current_node is not None:
            record.current_node = current_node
        if bundle_id is not None:
            record.bundle_id = bundle_id
        if report_id is not None:
            record.report_id = report_id
        if error_message is not None:
            record.error_message = error_message
        if finished:
            record.finished_at = datetime.now(UTC)
        record.updated_at = datetime.now(UTC)
        self._session.flush()
        return record

    def _require(self, run_id: str) -> AgentRunRecord:
        record = self.get(run_id)
        if record is None:
            raise KeyError(f"Unknown Agent run: {run_id}")
        return record


class AgentEvidenceRepository:
    """Index a persisted EvidenceBundle in PostgreSQL."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def index_bundle(self, bundle: EvidenceBundle) -> int:
        self._session.execute(
            delete(AgentEvidenceIndexRecord).where(
                AgentEvidenceIndexRecord.bundle_id == bundle.bundle_id
            )
        )
        count = 0
        for item in bundle.items:
            artifact_ref = bundle.artifact_refs.get(item.evidence_id)
            if artifact_ref is None:
                raise ValueError(f"Evidence {item.evidence_id} has no persisted artifact ref")
            self._session.add(
                AgentEvidenceIndexRecord(
                    bundle_id=bundle.bundle_id,
                    evidence_id=item.evidence_id,
                    case_id=bundle.case_id,
                    collection_id=bundle.collection_id,
                    evidence_type=item.evidence_type.value,
                    subtype=item.subtype,
                    authority=item.authority.value,
                    source_system=item.source_system,
                    source_key=item.source_key,
                    artifact_ref=artifact_ref,
                    contract_hash=item.contract_hash,
                    observed_at=item.observed_at,
                    collected_at=item.collected_at,
                )
            )
            count += 1
        self._session.flush()
        return count

    def list_for_bundle(self, bundle_id: str) -> tuple[AgentEvidenceIndexRecord, ...]:
        return tuple(
            self._session.scalars(
                select(AgentEvidenceIndexRecord)
                .where(AgentEvidenceIndexRecord.bundle_id == bundle_id)
                .order_by(AgentEvidenceIndexRecord.evidence_id)
            )
        )

    def count_for_bundle(self, bundle_id: str) -> int:
        value = self._session.scalar(
            select(func.count())
            .select_from(AgentEvidenceIndexRecord)
            .where(AgentEvidenceIndexRecord.bundle_id == bundle_id)
        )
        return int(value or 0)


class ProbeExecutionRepository:
    """Persist Probe execution metadata and its object-store reference."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def record(
        self,
        result: ProbeResult,
        *,
        run_id: str | None = None,
        status: str = "completed",
        statement: str | None = None,
        parameters: dict[str, Any] | None = None,
        max_rows: int | None = None,
        error_message: str | None = None,
    ) -> ProbeExecutionRecord:
        record = ProbeExecutionRecord(
            execution_id=result.execution_id,
            case_id=result.case_id,
            run_id=run_id,
            probe_id=result.probe_id,
            gate_id=result.gate_id,
            status=status,
            statement=statement,
            parameters=parameters or {},
            max_rows=max_rows,
            row_count=len(result.rows),
            raw_ref=result.raw_ref,
            stats=result.stats,
            error_message=error_message,
            started_at=result.started_at,
            completed_at=result.completed_at,
        )
        self._session.add(record)
        self._session.flush()
        return record

    def get(self, execution_id: str) -> ProbeExecutionRecord | None:
        return self._session.get(ProbeExecutionRecord, execution_id)


class AgentReportRepository:
    """Index rendered reports without storing their full payload in PostgreSQL."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def index(
        self,
        report: AgentRunReport,
        *,
        run_id: str,
        json_ref: str,
        markdown_ref: str,
    ) -> AgentReportIndexRecord:
        existing = self.get(report.report_id)
        if existing is not None:
            return existing
        record = AgentReportIndexRecord(
            report_id=report.report_id,
            case_id=report.case.case_id,
            run_id=run_id,
            bundle_id=report.bundle_id,
            report_type=report.report_type,
            authority=report.authority,
            schema_version=report.schema_version,
            contract_hash=report.contract_hash,
            json_ref=json_ref,
            markdown_ref=markdown_ref,
            evidence_refs=list(report.evidence_refs),
            generated_at=report.generated_at,
        )
        self._session.add(record)
        self._session.flush()
        return record

    def get(self, report_id: str) -> AgentReportIndexRecord | None:
        return self._session.get(AgentReportIndexRecord, report_id)

    def latest_for_run(self, run_id: str) -> AgentReportIndexRecord | None:
        return self._session.scalar(
            select(AgentReportIndexRecord)
            .where(AgentReportIndexRecord.run_id == run_id)
            .order_by(AgentReportIndexRecord.indexed_at.desc())
            .limit(1)
        )
