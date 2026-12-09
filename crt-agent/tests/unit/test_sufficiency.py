from __future__ import annotations

from crt_agent.analysis import assess_sufficiency
from crt_agent.contracts.models import (
    Fact,
    FactSheet,
    SemanticContext,
    SkillSelection,
)
from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
)
from crt_agent.facts.semantic import MissingGateSemantic, SemanticContextBuildResult


def test_assess_sufficiency_requests_registered_probe_for_missing_evidence() -> None:
    result = assess_sufficiency(
        fact_sheet=_fact_sheet(),
        bundle=_bundle(),
        semantic=_semantic(),
        skill_selection=SkillSelection(
            selected_skill_ids=("skill-1",),
            required_evidence_types=(EvidenceType.RUNTIME,),
            allowed_probe_ids=("probe-1",),
        ),
        registered_probe_ids=("probe-1",),
    )

    assert result.route == "needs_probe"
    assert result.candidate_probe_ids == ("probe-1",)


def test_assess_sufficiency_degrades_after_probe_attempt() -> None:
    result = assess_sufficiency(
        fact_sheet=_fact_sheet(),
        bundle=_bundle(),
        semantic=_semantic(),
        skill_selection=SkillSelection(
            selected_skill_ids=("skill-1",),
            required_evidence_types=(EvidenceType.RUNTIME,),
            allowed_probe_ids=("probe-1",),
        ),
        registered_probe_ids=("probe-1",),
        probe_attempted=True,
    )

    assert result.route == "facts_only"
    assert result.candidate_probe_ids == ("probe-1",)


def test_assess_sufficiency_routes_to_analysis_when_required_evidence_exists() -> None:
    result = assess_sufficiency(
        fact_sheet=_fact_sheet(),
        bundle=_bundle(_runtime_item()),
        semantic=_semantic(),
        skill_selection=SkillSelection(
            selected_skill_ids=("skill-1",),
            required_evidence_types=(EvidenceType.RUNTIME,),
        ),
    )

    assert result.route == "analysis_ready"


def test_assess_sufficiency_routes_to_facts_only_without_skill() -> None:
    result = assess_sufficiency(
        fact_sheet=_fact_sheet(),
        bundle=_bundle(_runtime_item()),
        semantic=_semantic(),
        skill_selection=SkillSelection(),
    )

    assert result.route == "facts_only"


def test_assess_sufficiency_stops_when_gate_semantics_are_missing() -> None:
    result = assess_sufficiency(
        fact_sheet=_fact_sheet(),
        bundle=_bundle(_runtime_item()),
        semantic=SemanticContextBuildResult(
            context=SemanticContext(),
            missing_gate_semantics=(
                MissingGateSemantic(
                    gate_id="IV-1-03",
                    gate_version="gate-v2",
                    reason="missing",
                ),
            ),
        ),
        skill_selection=SkillSelection(selected_skill_ids=("skill-1",)),
    )

    assert result.route == "stop"


def _fact_sheet() -> FactSheet:
    return FactSheet(
        confirmed_facts=(
            Fact(
                fact_type="gate_status",
                statement="IV-1-03 blocked",
                evidence_refs=("ev-gate",),
                gate_ids=("IV-1-03",),
            ),
        ),
        evidence_refs=("ev-gate",),
    )


def _semantic() -> SemanticContextBuildResult:
    return SemanticContextBuildResult(context=SemanticContext())


def _runtime_item() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.RUNTIME,
        subtype="generator_run",
        authority=EvidenceAuthority.RUNTIME_OBSERVED,
        source_system="generator",
        source_key="generator:run-1",
        summary="Generator run",
        payload={},
        scope=EvidenceScope(case_id="case-1"),
    )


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
