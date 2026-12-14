"""Assemble the shared facts-only and analysis AgentRunReport model."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Literal

from crt_agent.contracts.models import (
    AgentCase,
    AgentRunReport,
    AnalysisClaim,
    CheckRecommendation,
    FactSheet,
    SkillSelection,
    SufficiencyResult,
    ValidationResult,
)
from crt_agent.evidence.models import EvidenceBundle

ReportType = Literal["facts_only", "analysis", "partial", "failed"]
ReportAuthority = Literal["facts_only", "facts_and_hypotheses", "system_diagnostic"]


def build_agent_run_report(
    *,
    case: AgentCase,
    bundle: EvidenceBundle,
    fact_sheet: FactSheet,
    sufficiency: SufficiencyResult,
    skill_selection: SkillSelection | None = None,
    analysis_claims: Iterable[AnalysisClaim] = (),
    check_recommendations: Iterable[CheckRecommendation] = (),
    validation_result: ValidationResult | None = None,
    limitations: Iterable[str] = (),
    errors: Iterable[str] = (),
    history_case_ids: Iterable[str] = (),
    contract_hash: str | None = None,
) -> AgentRunReport:
    """Build a report while preserving the facts/hypotheses authority boundary."""

    claims = tuple(analysis_claims)
    recommendations = tuple(check_recommendations)
    error_items = list(errors)
    confirmed_or_conflicting_facts = (
        *fact_sheet.confirmed_facts,
        *fact_sheet.conflicts,
    )

    report_type: ReportType
    authority: ReportAuthority
    accepted_recommendations: tuple[CheckRecommendation, ...]
    if claims and validation_result is not None and not validation_result.passed:
        report_type = "partial"
        authority = "facts_only"
        accepted_claims: tuple[AnalysisClaim, ...] = ()
        accepted_recommendations = ()
        error_items.append("候选解释未通过机械校验，已降级为事实报告。")
    elif claims and validation_result is not None and validation_result.passed:
        report_type = "analysis"
        authority = "facts_and_hypotheses"
        accepted_claims = claims
        accepted_recommendations = recommendations
    elif not confirmed_or_conflicting_facts and error_items:
        report_type = "failed"
        authority = "system_diagnostic"
        accepted_claims = ()
        accepted_recommendations = ()
    else:
        report_type = "facts_only"
        authority = "facts_only"
        accepted_claims = ()
        accepted_recommendations = (
            recommendations if validation_result is not None and validation_result.passed else ()
        )

    evidence_refs = {
        *fact_sheet.evidence_refs,
        *(
            evidence_ref
            for fact in confirmed_or_conflicting_facts
            for evidence_ref in fact.evidence_refs
        ),
        *(evidence_ref for claim in accepted_claims for evidence_ref in claim.evidence_refs),
        *(
            evidence_ref
            for recommendation in accepted_recommendations
            for evidence_ref in recommendation.evidence_refs
        ),
    }
    inferred_contract_hashes = {
        item.contract_hash for item in bundle.items if item.contract_hash is not None
    }
    effective_contract_hash = contract_hash
    if effective_contract_hash is None and len(inferred_contract_hashes) == 1:
        effective_contract_hash = next(iter(inferred_contract_hashes))

    return AgentRunReport(
        report_type=report_type,
        authority=authority,
        case=case,
        bundle_id=bundle.bundle_id,
        fact_sheet=fact_sheet,
        skill_selection=skill_selection,
        sufficiency=sufficiency,
        analysis_claims=accepted_claims,
        check_recommendations=accepted_recommendations,
        validation_result=validation_result,
        limitations=tuple(dict.fromkeys(limitations)),
        errors=tuple(dict.fromkeys(error_items)),
        evidence_refs=tuple(sorted(evidence_refs)),
        history_case_ids=tuple(sorted(dict.fromkeys(history_case_ids))),
        contract_hash=effective_contract_hash,
    )
