from __future__ import annotations

from datetime import date

from crt_agent.contracts.models import (
    AgentCase,
    AnalysisClaim,
    CheckRecommendation,
    CheckTarget,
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


def test_claim_validation_checks_refs_facts_and_datasets():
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
        statement="可能是迟到数据导致配对缺口",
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


def test_claim_action_wording_is_warning_not_error() -> None:
    evidence = _evidence(dataset_ids=("dwd.consume",))
    fact = Fact(
        fact_type="gate_status",
        statement="IV-1-03 blocked",
        evidence_refs=(evidence.evidence_id,),
    )
    claim = AnalysisClaim(
        kind="hypothesis",
        statement="可能是上游丢失，必要时需要重跑，但当前不能确认",
        evidence_refs=(evidence.evidence_id,),
        fact_ids=(fact.fact_id,),
    )

    result = validate_analysis_claims(
        (claim,),
        bundle=_bundle(evidence),
        fact_sheet=FactSheet(
            confirmed_facts=(fact,),
            evidence_refs=(evidence.evidence_id,),
        ),
    )

    assert result.passed
    assert result.errors == ()
    assert any("提及执行动作词" in warning for warning in result.warnings)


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


def test_legacy_recommendation_without_structured_fields_still_loads() -> None:
    recommendation = CheckRecommendation.model_validate(
        {
            "recommendation_id": "recommendation-legacy",
            "statement": "检查 orphan leave 的会话键分布",
            "evidence_refs": ["ev-old"],
        }
    )

    assert recommendation.check_type is None
    assert not recommendation.target.has_target()
    assert recommendation.rationale == ""


def test_structured_recommendation_ignores_negated_action_words() -> None:
    evidence = _evidence(
        dataset_ids=("dwd.consume",),
        component_ids=("Spark-shell",),
    )
    fact = Fact(
        fact_type="lineage_producer_status",
        statement="Spark-shell 生产端状态为 stopped",
        evidence_refs=(evidence.evidence_id,),
        component_ids=("Spark-shell",),
    )
    recommendation = CheckRecommendation(
        check_type="inspect_lineage",
        target=CheckTarget(component_ids=("Spark-shell",)),
        rationale="只读核对采集端状态，不重跑任何检查",
        statement="只读检查实际血缘：只读核对采集端状态，不重跑任何检查",
        evidence_refs=(evidence.evidence_id,),
        fact_ids=(fact.fact_id,),
    )

    result = validate_analysis_claims(
        (),
        bundle=_bundle(evidence),
        fact_sheet=FactSheet(
            confirmed_facts=(fact,),
            evidence_refs=(evidence.evidence_id,),
        ),
        recommendations=(recommendation,),
    )

    assert result.passed
    assert result.errors == ()
    assert result.invalid_item_ids == ()
    assert result.actions_checked[:1] == ("inspect_record",)


def test_structured_recommendation_rejects_unknown_target() -> None:
    evidence = _evidence(dataset_ids=("dwd.consume",))
    recommendation = CheckRecommendation(
        check_type="inspect_lineage",
        target=CheckTarget(component_ids=("missing-component",)),
        rationale="查看实际血缘",
        statement="只读检查实际血缘（组件 missing-component）：查看实际血缘",
        evidence_refs=(evidence.evidence_id,),
    )

    result = validate_analysis_claims(
        (),
        bundle=_bundle(evidence),
        fact_sheet=FactSheet(evidence_refs=(evidence.evidence_id,)),
        recommendations=(recommendation,),
    )

    assert not result.passed
    assert result.invalid_item_ids == (recommendation.recommendation_id,)
    assert any("target.component_ids" in error for error in result.errors)


def test_report_builder_drops_only_invalid_recommendation() -> None:
    evidence = _evidence(dataset_ids=("dwd.consume",))
    fact = Fact(
        fact_type="gate_status",
        statement="IV-1-03 blocked",
        evidence_refs=(evidence.evidence_id,),
    )
    claim = AnalysisClaim(
        kind="hypothesis",
        statement="可能是迟到数据",
        evidence_refs=(evidence.evidence_id,),
        fact_ids=(fact.fact_id,),
    )
    invalid_recommendation = CheckRecommendation(
        check_type="inspect_lineage",
        target=CheckTarget(component_ids=("missing-component",)),
        rationale="查看不存在的血缘组件",
        statement="只读检查实际血缘（组件 missing-component）",
        evidence_refs=(evidence.evidence_id,),
        fact_ids=(fact.fact_id,),
    )
    fact_sheet = FactSheet(
        confirmed_facts=(fact,),
        evidence_refs=(evidence.evidence_id,),
    )
    validation = validate_analysis_claims(
        (claim,),
        bundle=_bundle(evidence),
        fact_sheet=fact_sheet,
        recommendations=(invalid_recommendation,),
    )

    report = build_agent_run_report(
        case=_case(),
        bundle=_bundle(evidence),
        fact_sheet=fact_sheet,
        sufficiency=SufficiencyResult(route="analysis_ready"),
        analysis_claims=(claim,),
        check_recommendations=(invalid_recommendation,),
        validation_result=validation,
    )

    assert not validation.passed
    assert validation.invalid_item_ids == (invalid_recommendation.recommendation_id,)
    assert report.report_type == "partial"
    assert report.authority == "facts_and_hypotheses"
    assert report.analysis_claims == (claim,)
    assert report.check_recommendations == ()
    assert any("已丢弃 1 条" in error for error in report.errors)


def _evidence(
    *,
    dataset_ids: tuple[str, ...],
    component_ids: tuple[str, ...] = (),
) -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="finding",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key="gate:IV-1-03",
        summary="IV-1-03 blocked",
        payload={"gate_id": "IV-1-03"},
        scope=EvidenceScope(
            case_id="case-1",
            dataset_ids=dataset_ids,
            component_ids=component_ids,
        ),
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
