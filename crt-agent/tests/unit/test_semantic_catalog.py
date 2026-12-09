from __future__ import annotations

import pytest
from pydantic import ValidationError

from crt_agent.catalog.semantic_catalog import (
    CRT_GATE_V2_SEMANTIC_CATALOG,
    SemanticCatalogDefinition,
    current_gate_ids,
)
from crt_agent.catalog.semantic_import import (
    load_planned_lineage,
    validate_catalog_against_lineage,
)
from crt_agent.catalog.semantic_repository import ResolvedGateSemantic
from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
)
from crt_agent.facts.semantic import build_semantic_context

EXPECTED_GATES = {
    "DR-1-01",
    "IV-1-01",
    "IV-1-02",
    "IV-1-03",
    "IV-1-04",
    "IV-2-01",
    "IV-2-03",
    "RC-2-01",
    "RC-2-02",
}


def test_semantic_catalog_covers_current_gate_v2_rule_set():
    assert set(current_gate_ids()) == EXPECTED_GATES


def test_record_pairing_example_is_derived_from_gate_implementation():
    gate = next(item for item in CRT_GATE_V2_SEMANTIC_CATALOG.gates if item.gate_id == "IV-1-03")
    assert gate.semantic_type_id == "record_pairing_check"
    assert gate.slots["child_record"] == "leave_item"
    assert gate.slots["parent_record"] == "enter_item"
    assert gate.slots["join_keys"] == ["user_id", "session_id", "item_id"]


def test_semantic_gate_set_and_datasets_match_planned_lineage():
    lineage = load_planned_lineage("../lineage/crt_plan_lineage.json")
    validate_catalog_against_lineage(CRT_GATE_V2_SEMANTIC_CATALOG, lineage)


def test_semantic_catalog_rejects_missing_required_slot():
    payload = CRT_GATE_V2_SEMANTIC_CATALOG.model_dump(mode="python")
    payload["gates"][3]["slots"].pop("failure_measure")
    with pytest.raises(ValidationError, match="missing semantic slots"):
        SemanticCatalogDefinition.model_validate(payload)


class FakeReader:
    def __init__(self, semantics: dict[tuple[str, str], ResolvedGateSemantic]) -> None:
        self._semantics = semantics

    def get_gate_semantics(
        self,
        gate_versions: dict[str, str],
    ) -> dict[tuple[str, str], ResolvedGateSemantic]:
        return {
            key: value
            for key, value in self._semantics.items()
            if gate_versions.get(key[0]) == key[1]
        }


def test_build_semantic_context_composes_exact_gate_and_metric_semantics():
    gate = EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="finding",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key="gate-1:IV-1-03",
        summary="IV-1-03 blocked",
        payload={"gate_id": "IV-1-03", "policy_version": "gate-v2"},
        scope=EvidenceScope(case_id="case-1"),
    )
    metric = EvidenceItem.build(
        evidence_type=EvidenceType.SEMANTIC,
        subtype="metric_definition",
        authority=EvidenceAuthority.SEMANTIC_CONTRACT,
        source_system="semantic.metric_dict",
        source_key="F-04:metric-definitions-v1.3",
        summary="F-04 CTR",
        payload={
            "metric_id": "F-04",
            "name": "CTR",
            "definition": "点击率",
        },
        scope=EvidenceScope(case_id="case-1"),
    )
    resolved = ResolvedGateSemantic(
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
    result = build_semantic_context(
        _bundle(gate, metric),
        FakeReader({("IV-1-03", "gate-v2"): resolved}),
    )

    assert result.complete
    assert result.context.gate("IV-1-03")["semantic_type_id"] == "record_pairing_check"
    assert result.context.metric("F-04")["name"] == "CTR"
    assert result.context.source_evidence_ids == (metric.evidence_id,)


def test_build_semantic_context_does_not_fallback_when_semantics_are_missing():
    gate = EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="finding",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key="gate-1:IV-1-03",
        summary="IV-1-03 blocked",
        payload={"gate_id": "IV-1-03", "policy_version": "gate-v2"},
        scope=EvidenceScope(case_id="case-1"),
    )
    result = build_semantic_context(_bundle(gate), FakeReader({}))

    assert not result.complete
    assert result.context.gate_specs == {}
    assert result.missing_gate_semantics[0].gate_id == "IV-1-03"


def _bundle(*items: EvidenceItem) -> EvidenceBundle:
    return EvidenceBundle(
        bundle_id="bundle-0123456789abcdef01234567",
        case_id="case-1",
        collection_id="collection-1",
        status="complete",
        items=items,
        coverage=(),
        issues=(),
    )
