"""Validate references, targets, data permissions and legacy action text."""

from __future__ import annotations

import re
from collections.abc import Iterable

from pydantic import BaseModel, ConfigDict

from crt_agent.analysis.check_targets import (
    collect_allowed_check_targets,
    validate_check_target,
)
from crt_agent.contracts.models import (
    CHECK_TYPES,
    AnalysisClaim,
    CheckRecommendation,
    FactSheet,
    ValidationResult,
)
from crt_agent.evidence.models import EvidenceBundle

DEFAULT_FORBIDDEN_ACTIONS = (
    r"\b(?:re-?run|rerun|backfill|remediate|rollback|repair|delete|drop|truncate)\b",
    r"(?:重跑|补数|修复|回滚|删除|清空|写回|自动执行|自动修复)",
)


class ClaimValidationPolicy(BaseModel):
    """Mechanically enforceable analysis policy."""

    model_config = ConfigDict(frozen=True)

    allowed_dataset_ids: frozenset[str] | None = None
    # Kept for legacy free-text recommendations and claims written before
    # structured check_type/target metadata existed.
    forbidden_action_patterns: tuple[str, ...] = DEFAULT_FORBIDDEN_ACTIONS


def validate_analysis_claims(
    claims: Iterable[AnalysisClaim],
    *,
    bundle: EvidenceBundle,
    fact_sheet: FactSheet,
    recommendations: Iterable[CheckRecommendation] = (),
    policy: ClaimValidationPolicy | None = None,
) -> ValidationResult:
    """Validate claims without judging whether their reasoning is persuasive."""

    effective_policy = policy or ClaimValidationPolicy()
    evidence_by_id = {item.evidence_id: item for item in bundle.items}
    fact_ids = {fact.fact_id for fact in (*fact_sheet.confirmed_facts, *fact_sheet.conflicts)}
    allowed_targets = collect_allowed_check_targets(bundle, fact_sheet)

    errors: list[str] = []
    warnings: list[str] = []
    invalid_item_ids: set[str] = set()
    evidence_refs_checked: set[str] = set()
    dataset_ids_checked: set[str] = set()

    for claim in claims:
        error_start = len(errors)
        if not claim.statement.strip():
            errors.append(f"{claim.claim_id}: statement 不能为空")
        if not claim.evidence_refs:
            errors.append(f"{claim.claim_id}: 至少需要引用一条 EvidenceItem")

        for evidence_ref in claim.evidence_refs:
            evidence_refs_checked.add(evidence_ref)
            evidence = evidence_by_id.get(evidence_ref)
            if evidence is None:
                errors.append(f"{claim.claim_id}: evidence ref 不存在于当前 Bundle: {evidence_ref}")
                continue
            dataset_ids_checked.update(evidence.scope.dataset_ids)
            if effective_policy.allowed_dataset_ids is not None:
                unauthorized = sorted(
                    set(evidence.scope.dataset_ids) - effective_policy.allowed_dataset_ids
                )
                if unauthorized:
                    errors.append(
                        f"{claim.claim_id}: evidence {evidence_ref} 引用了未授权数据集："
                        + ", ".join(unauthorized)
                    )

        for fact_id in claim.fact_ids:
            if fact_id not in fact_ids:
                errors.append(f"{claim.claim_id}: fact_id 不存在于当前 FactSheet: {fact_id}")

        # A Claim is explanatory text, not an executable action. Keep the
        # legacy pattern as an advisory warning instead of rejecting valid
        # analysis because of phrases such as "不重跑" or "无需修复".
        for pattern in effective_policy.forbidden_action_patterns:
            if re.search(pattern, claim.statement, flags=re.IGNORECASE):
                warnings.append(
                    f"{claim.claim_id}: statement 提及执行动作词，请人工确认它只是描述：{pattern}"
                )
        if len(errors) > error_start:
            invalid_item_ids.add(claim.claim_id)

    for recommendation in recommendations:
        label = f"recommendation {recommendation.recommendation_id}"
        error_start = len(errors)
        if not recommendation.statement.strip():
            errors.append(f"{label}: statement 不能为空")
        if not recommendation.evidence_refs:
            errors.append(f"{label}: 至少需要引用一条 EvidenceItem")

        for evidence_ref in recommendation.evidence_refs:
            evidence_refs_checked.add(evidence_ref)
            evidence = evidence_by_id.get(evidence_ref)
            if evidence is None:
                errors.append(f"{label}: evidence ref 不存在于当前 Bundle: {evidence_ref}")
                continue
            dataset_ids_checked.update(evidence.scope.dataset_ids)
            if effective_policy.allowed_dataset_ids is not None:
                unauthorized = sorted(
                    set(evidence.scope.dataset_ids) - effective_policy.allowed_dataset_ids
                )
                if unauthorized:
                    errors.append(
                        f"{label}: evidence {evidence_ref} 引用了未授权数据集："
                        + ", ".join(unauthorized)
                    )

        for fact_id in recommendation.fact_ids:
            if fact_id not in fact_ids:
                errors.append(f"{label}: fact_id 不存在于当前 FactSheet: {fact_id}")

        if recommendation.check_type is None:
            # Legacy recommendation without structured action metadata.
            for pattern in effective_policy.forbidden_action_patterns:
                if re.search(pattern, recommendation.statement, flags=re.IGNORECASE):
                    errors.append(f"{label}: statement 包含禁止的执行动作：{pattern}")
        else:
            if not recommendation.target.has_target():
                errors.append(f"{label}: target 至少需要包含一个可解析的标识")
            target_errors = validate_check_target(recommendation.target, allowed_targets)
            for target_error in target_errors:
                errors.append(f"{label}: {target_error}")
            if effective_policy.allowed_dataset_ids is not None:
                unauthorized_targets = sorted(
                    set(recommendation.target.dataset_ids) - effective_policy.allowed_dataset_ids
                )
                if unauthorized_targets:
                    errors.append(
                        f"{label}: target 引用了未授权数据集：" + ", ".join(unauthorized_targets)
                    )
        if len(errors) > error_start:
            invalid_item_ids.add(recommendation.recommendation_id)

    return ValidationResult(
        passed=not errors,
        errors=tuple(dict.fromkeys(errors)),
        warnings=tuple(dict.fromkeys(warnings)),
        invalid_item_ids=tuple(sorted(invalid_item_ids)),
        evidence_refs_checked=tuple(sorted(evidence_refs_checked)),
        dataset_ids_checked=tuple(sorted(dataset_ids_checked)),
        actions_checked=(*CHECK_TYPES, *effective_policy.forbidden_action_patterns),
    )
