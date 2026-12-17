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

    validation_failed = validation_result is not None and not validation_result.passed
    invalid_item_ids = (
        set(validation_result.invalid_item_ids)
        if validation_result is not None and validation_failed
        else set()
    )
    accepted_claims: tuple[AnalysisClaim, ...]
    accepted_recommendations: tuple[CheckRecommendation, ...]

    if validation_failed:
        if invalid_item_ids:
            accepted_claims = tuple(
                claim for claim in claims if claim.claim_id not in invalid_item_ids
            )
            accepted_recommendations = tuple(
                item for item in recommendations if item.recommendation_id not in invalid_item_ids
            )
            dropped_count = (
                len(claims)
                + len(recommendations)
                - len(accepted_claims)
                - len(accepted_recommendations)
            )
            if dropped_count:
                error_items.append(f"已丢弃 {dropped_count} 条未通过机械校验的候选内容。")
            else:
                invalid_item_ids = set()
        else:
            accepted_claims = ()
            accepted_recommendations = ()

        if not invalid_item_ids:
            accepted_claims = ()
            accepted_recommendations = ()
            error_items.append("候选解释未通过机械校验，已降级为事实报告。")
    elif validation_result is not None and validation_result.passed:
        accepted_claims = claims
        accepted_recommendations = recommendations
    else:
        accepted_claims = ()
        accepted_recommendations = ()

    report_type: ReportType
    authority: ReportAuthority
    if accepted_claims:
        report_type = "partial" if validation_failed else "analysis"
        authority = "facts_and_hypotheses"
    elif validation_failed and claims:
        report_type = "partial"
        authority = "facts_only"
    elif not confirmed_or_conflicting_facts and error_items and not accepted_recommendations:
        report_type = "failed"
        authority = "system_diagnostic"
    else:
        report_type = "facts_only"
        authority = "facts_only"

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
