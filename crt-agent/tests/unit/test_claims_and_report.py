from __future__ import annotations

from datetime import date

from crt_agent.contracts.models import (
    AgentCase,
    AnalysisClaim,
    CheckRecommendation,
    Fact,
    FactSheet,
    SufficiencyResult,
    ValidationResult,
)
from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
)
from crt_agent.report.builder import build_agent_run_report
from crt_agent.validation.claims import ClaimValidationPolicy, validate_analysis_claims


def test_claim_validation_checks_refs_facts_datasets_and_actions():
    evidence = _evidence(dataset_ids=("dwd.consume",))
    bundle = _bundle(evidence)
    fact = Fact(
        fact_type="gate_status",
        statement="IV-1-03 blocked",
        evidence_refs=(evidence.evidence_id,),
    )
    fact_sheet = FactSheet(
        confirmed_facts=(fact,),
        evidence_refs=(evidence.evidence_id,),
    )
    claim = AnalysisClaim(
        kind="hypothesis",
        statement="建议重跑批任务并修复配对 SQL",
        evidence_refs=(evidence.evidence_id, "missing-evidence"),
        fact_ids=(fact.fact_id, "missing-fact"),
    )

    result = validate_analysis_claims(
        (claim,),
        bundle=bundle,
        fact_sheet=fact_sheet,
        policy=ClaimValidationPolicy(
            allowed_dataset_ids=frozenset({"dwd.exposure"}),
        ),
    )

    assert not result.passed
    assert any("evidence ref 不存在" in error for error in result.errors)
    assert any("fact_id 不存在" in error for error in result.errors)
    assert any("未授权数据集" in error for error in result.errors)
    assert any("禁止的执行动作" in error for error in result.errors)


def test_report_builder_degrades_invalid_analysis_to_facts_only():
    evidence = _evidence(dataset_ids=("dwd.consume",))
    bundle = _bundle(evidence)
    fact = Fact(
        fact_type="gate_status",
        statement="IV-1-03 blocked",
        evidence_refs=(evidence.evidence_id,),
    )
    fact_sheet = FactSheet(confirmed_facts=(fact,))
    claim = AnalysisClaim(
        kind="hypothesis",
        statement="可能是迟到数据",
        evidence_refs=(evidence.evidence_id,),
    )
    report = build_agent_run_report(
        case=_case(),
        bundle=bundle,
        fact_sheet=fact_sheet,
        sufficiency=SufficiencyResult(route="analysis_ready"),
        analysis_claims=(claim,),
        validation_result=ValidationResult(
            passed=False,
            errors=("bad reference",),
        ),
    )

    assert report.report_type == "partial"
    assert report.authority == "facts_only"
    assert report.analysis_claims == ()
    assert "降级为事实报告" in report.errors[0]


def test_report_builder_accepts_valid_analysis():
    evidence = _evidence(dataset_ids=("dwd.consume",))
    bundle = _bundle(evidence)
    fact_sheet = FactSheet()
    claim = AnalysisClaim(
        kind="hypothesis",
        statement="可能是迟到数据",
        evidence_refs=(evidence.evidence_id,),
    )
    report = build_agent_run_report(
        case=_case(),
        bundle=bundle,
        fact_sheet=fact_sheet,
        sufficiency=SufficiencyResult(route="analysis_ready"),
        analysis_claims=(claim,),
        validation_result=ValidationResult(passed=True),
    )

    assert report.report_type == "analysis"
    assert report.authority == "facts_and_hypotheses"
    assert report.analysis_claims == (claim,)


def test_report_builder_preserves_validated_check_recommendations() -> None:
    evidence = _evidence(dataset_ids=("dwd.consume",))
    bundle = _bundle(evidence)
    recommendation = CheckRecommendation(
        statement="检查 orphan leave 的 user/session/item 分布",
        evidence_refs=(evidence.evidence_id,),
    )

    validation = validate_analysis_claims(
        (),
        bundle=bundle,
        fact_sheet=FactSheet(),
        recommendations=(recommendation,),
    )
    report = build_agent_run_report(
        case=_case(),
        bundle=bundle,
        fact_sheet=FactSheet(),
        sufficiency=SufficiencyResult(route="facts_only"),
        check_recommendations=(recommendation,),
        validation_result=validation,
    )

    assert validation.passed
    assert report.report_type == "facts_only"
    assert report.check_recommendations == (recommendation,)
    assert evidence.evidence_id in report.evidence_refs


def test_claim_validation_rejects_forbidden_recommendation_action() -> None:
    evidence = _evidence(dataset_ids=("dwd.consume",))
    recommendation = CheckRecommendation(
        statement="重跑 DWD 并修复配对",
        evidence_refs=(evidence.evidence_id,),
    )

    result = validate_analysis_claims(
        (),
        bundle=_bundle(evidence),
        fact_sheet=FactSheet(),
        recommendations=(recommendation,),
    )

    assert not result.passed
    assert any("禁止的执行动作" in error for error in result.errors)


def _evidence(*, dataset_ids: tuple[str, ...]) -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="finding",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key="gate:IV-1-03",
        summary="IV-1-03 blocked",
        payload={"gate_id": "IV-1-03"},
        scope=EvidenceScope(case_id="case-1", dataset_ids=dataset_ids),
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


def _case() -> AgentCase:
    return AgentCase(
        case_id="case-1",
        trigger_type="gate_run",
        target_dt=date(2026, 11, 20),
        gate_run_id="gate-1",
    )
