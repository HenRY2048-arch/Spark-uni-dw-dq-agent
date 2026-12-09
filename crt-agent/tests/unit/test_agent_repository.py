from __future__ import annotations

from datetime import UTC, date, datetime

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

import crt_agent.catalog.models  # noqa: F401
from crt_agent.contracts.models import (
    AgentCase,
    AgentRunReport,
    FactSheet,
    SufficiencyResult,
)
from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
    QualityWindow,
)
from crt_agent.persistence.agent_models import AgentReportIndexRecord
from crt_agent.persistence.agent_repository import (
    AgentCaseRepository,
    AgentEvidenceRepository,
    AgentReportRepository,
    AgentRunRepository,
)
from crt_agent.persistence.database import Base


def test_agent_domain_repositories_round_trip():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)

    with Session(engine, expire_on_commit=False) as session:
        case = AgentCase(
            case_id="case-1",
            trigger_type="gate_run",
            target_dt=date(2026, 11, 20),
            gate_run_id="gate-1",
            spark_application_ids=("app-1",),
            generator_manifest_path="/tmp/generator.json",
            include_airflow_task_logs=True,
            stream_windows=(
                QualityWindow(
                    name="heat-1h",
                    start=datetime(2026, 11, 20, tzinfo=UTC),
                    end=datetime(2026, 11, 20, 1, tzinfo=UTC),
                ),
            ),
        )
        AgentCaseRepository(session).create(case)
        stored_case = AgentCaseRepository(session).get("case-1")
        assert stored_case is not None
        assert stored_case.spark_application_ids == ["app-1"]
        assert stored_case.include_airflow_task_logs
        assert stored_case.stream_windows[0]["name"] == "heat-1h"
        run = AgentRunRepository(session).create(run_id="run-1", case_id="case-1")
        AgentRunRepository(session).update(
            "run-1",
            status="completed",
            bundle_id="bundle-0123456789abcdef01234567",
            report_id="report-1",
            finished=True,
        )

        item = EvidenceItem.build(
            evidence_type=EvidenceType.GATE,
            subtype="finding",
            authority=EvidenceAuthority.GATE_AUTHORITATIVE,
            source_system="crt-gate",
            source_key="gate-1:IV-1-03",
            summary="blocked",
            payload={"gate_id": "IV-1-03"},
            scope=EvidenceScope(case_id="case-1"),
        )
        bundle = EvidenceBundle(
            bundle_id="bundle-0123456789abcdef01234567",
            case_id="case-1",
            collection_id="collection-1",
            status="complete",
            items=(item,),
            coverage=(),
            issues=(),
            artifact_refs={
                item.evidence_id: (
                    f"runs/case-1/collections/collection-1/evidence/gate/{item.evidence_id}.json"
                )
            },
        )
        assert AgentEvidenceRepository(session).index_bundle(bundle) == 1
        assert AgentEvidenceRepository(session).count_for_bundle(bundle.bundle_id) == 1

        report = AgentRunReport(
            report_id="report-1",
            report_type="facts_only",
            authority="facts_only",
            case=case,
            bundle_id=bundle.bundle_id,
            fact_sheet=FactSheet(),
            sufficiency=SufficiencyResult(route="facts_only"),
            generated_at=datetime.now(UTC),
        )
        AgentReportRepository(session).index(
            report,
            run_id=run.run_id,
            json_ref="agent/runs/case-1/report.json",
            markdown_ref="agent/runs/case-1/report.md",
        )
        session.commit()

        assert AgentRunRepository(session).get("run-1").status == "completed"
        indexed = AgentReportRepository(session).latest_for_run("run-1")
        assert isinstance(indexed, AgentReportIndexRecord)
        assert indexed.report_type == "facts_only"
