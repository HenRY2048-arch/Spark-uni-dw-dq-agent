from __future__ import annotations

from crt_agent.catalog.semantic_repository import ResolvedGateSemantic
from crt_agent.evidence.models import EvidenceCollectionRequest, EvidenceType
from crt_agent.evidence.sources.gate import GateEvidenceSource
from crt_agent.evidence.sources.lineage import _canonical_dataset, _dataset_alias_map
from crt_agent.evidence.sources.semantic import SemanticEvidenceSource
from crt_agent.providers.common import IntegrityAssessment
from crt_agent.providers.gate.provider_models import (
    GateEvidenceRequest,
    GateEvidenceResult,
    GateFindingEvidence,
)
from crt_agent.providers.lineage import OpenLineageDataset, PlannedLineageReader


class FakeGateProvider:
    async def build_evidence(self, request: GateEvidenceRequest) -> GateEvidenceResult:
        finding = GateFindingEvidence(
            gate_id="IV-1-03",
            gate_class="IV",
            level=1,
            status="blocked",
            action="G0",
            metric_value=109.0,
            threshold="orphan=0",
            detail="orphan=109",
            table="dwd/consume",
            primary_dataset_id="dwd.consume",
            affected_dataset_ids=["dwd.consume"],
            run_id=request.gate_run_id,
            dt=request.target_dt,
            policy_version="gate-v2",
            contract_hash="contract-hash",
            input_fingerprint="input-fingerprint",
        )
        return GateEvidenceResult(
            request=request,
            integrity=IntegrityAssessment(status="complete"),
            findings=[finding],
            source_refs={"gate_report": "ops/reports/run_id=gate-1/gate-report.json"},
        )


async def test_gate_evidence_preserves_policy_version_for_semantic_lookup():
    source = GateEvidenceSource(FakeGateProvider())  # type: ignore[arg-type]
    result = await source.collect(_request())
    finding = next(item for item in result.items if item.subtype == "finding")

    assert finding.payload["policy_version"] == "gate-v2"


class FakeSemanticReader:
    async def read_all(self) -> list[ResolvedGateSemantic]:
        return [
            ResolvedGateSemantic(
                gate_id="IV-1-03",
                gate_version="gate-v2",
                semantic_type_id="record_pairing_check",
                semantic_type_version="1",
                meaning="消费记录配对闭环",
                algorithm_ref="GateRunner.scala#consumePairing",
                slots_schema={},
                slots={"failure_measure": "orphan"},
                status_semantics={"blocked": "阻断"},
            )
        ]


async def test_database_semantic_reader_is_normalized_to_evidence_items():
    source = SemanticEvidenceSource(database_gate_semantics=FakeSemanticReader())
    result = await source.collect(_request(metric_dictionary_enabled=False))

    assert result.items[0].evidence_type == EvidenceType.SEMANTIC
    assert result.items[0].payload["semantic_type_id"] == "record_pairing_check"


async def test_openlineage_delta_children_map_to_planned_dataset():
    planned = await PlannedLineageReader().read("../lineage/crt_plan_lineage.json")
    unresolved: set[str] = set()
    canonical = _canonical_dataset(
        OpenLineageDataset(
            namespace="s3://crt-lake",
            name="ods/events/_delta_log/00000000000000000050.checkpoint.parquet",
        ),
        _dataset_alias_map(planned),
        unresolved,
    )

    assert canonical == "ods.events"
    assert unresolved == set()


def _request(*, metric_dictionary_enabled: bool = True) -> EvidenceCollectionRequest:
    return EvidenceCollectionRequest(
        case_id="case-1",
        collection_id="collection-1",
        gate_run_id="gate-1",
        target_dt="2026-11-20",
        metric_dictionary_enabled=metric_dictionary_enabled,
    )
