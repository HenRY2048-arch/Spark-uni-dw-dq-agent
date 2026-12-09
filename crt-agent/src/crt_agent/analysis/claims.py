from __future__ import annotations

import json
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from crt_agent.contracts.models import (
    AgentCase,
    AnalysisClaim,
    CheckRecommendation,
    FactSheet,
    SkillSelection,
)
from crt_agent.evidence.models import EvidenceBundle
from crt_agent.facts.semantic import SemanticContextBuildResult
from crt_agent.llm.base import LLMAdapter

from .json_output import extract_json_object

if TYPE_CHECKING:
    from .skill_registry import SkillInfo


class ClaimGenerationError(RuntimeError):
    """模型未能生成符合结构要求的候选解释。"""


class ClaimGenerationResult(BaseModel):
    """Model-produced hypotheses and read-only follow-up checks."""

    model_config = ConfigDict(frozen=True)

    claims: tuple[AnalysisClaim, ...] = ()
    recommendations: tuple[CheckRecommendation, ...] = ()


class _ClaimDraft(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["hypothesis", "assessment"]
    statement: str
    evidence_refs: list[str] = Field(default_factory=list)
    fact_ids: list[str] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=list)
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)


class _RecommendationDraft(BaseModel):
    model_config = ConfigDict(extra="forbid")

    statement: str
    evidence_refs: list[str] = Field(default_factory=list)
    fact_ids: list[str] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=list)


class ClaimGenerator:
    """调用 LLM 生成候选解释，不做门禁判断和事实推导。"""

    def __init__(self, llm: LLMAdapter, *, max_attempts: int = 2) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts 必须大于等于 1")
        self._llm = llm
        self._max_attempts = max_attempts

    async def generate(
        self,
        *,
        case: AgentCase,
        bundle: EvidenceBundle,
        fact_sheet: FactSheet,
        semantic: SemanticContextBuildResult,
        skill_selection: SkillSelection,
        skills: Iterable[SkillInfo] = (),
    ) -> ClaimGenerationResult:
        if not skill_selection.selected_skill_ids:
            raise ClaimGenerationError("没有选中 Skill，不能生成候选解释")

        context = _build_context(
            case=case,
            bundle=bundle,
            fact_sheet=fact_sheet,
            semantic=semantic,
            skill_selection=skill_selection,
            skills=skills,
        )
        system = (
            "你是 CRT 数仓诊断分析器。"
            "FactSheet 中的内容是已确认事实，不能改写或新增。"
            "你只能输出候选解释或评估，不能声称已确认根因。"
            "所有 evidence_refs 和 fact_ids 必须来自输入。"
            "检查建议只能提出只读核验，不能提出重跑、修复、补数或修改状态。"
            "只能输出 JSON，格式为 "
            '{"claims":[{"kind":"hypothesis|assessment","statement":"...",'
            '"evidence_refs":["..."],"fact_ids":["..."],'
            '"limitations":["..."],"confidence":0.0}],'
            '"recommendations":[{"statement":"...","evidence_refs":["..."],'
            '"fact_ids":["..."],"limitations":["..."]}]}。'
        )
        user_payload = json.dumps(context, ensure_ascii=False, sort_keys=True)
        last_error: Exception | None = None
        for attempt in range(1, self._max_attempts + 1):
            feedback = ""
            if last_error is not None:
                feedback = f"\n上次输出无效，请修正：{last_error}"
            text, _, _ = await self._llm.complete(
                system,
                user_payload + feedback,
                max_tokens=1600,
            )
            try:
                payload = extract_json_object(text)
                raw_claims = payload.get("claims")
                if not isinstance(raw_claims, list):
                    raise ValueError("claims 必须是数组")
                raw_recommendations = payload.get("recommendations", [])
                if not isinstance(raw_recommendations, list):
                    raise ValueError("recommendations 必须是数组")
                claim_drafts = [_ClaimDraft.model_validate(item) for item in raw_claims]
                recommendation_drafts = [
                    _RecommendationDraft.model_validate(item) for item in raw_recommendations
                ]
                return ClaimGenerationResult(
                    claims=tuple(
                        AnalysisClaim(
                            kind=draft.kind,
                            statement=draft.statement,
                            evidence_refs=tuple(draft.evidence_refs),
                            fact_ids=tuple(draft.fact_ids),
                            limitations=tuple(draft.limitations),
                            confidence=draft.confidence,
                        )
                        for draft in claim_drafts
                    ),
                    recommendations=tuple(
                        CheckRecommendation(
                            statement=draft.statement,
                            evidence_refs=tuple(draft.evidence_refs),
                            fact_ids=tuple(draft.fact_ids),
                            limitations=tuple(draft.limitations),
                        )
                        for draft in recommendation_drafts
                    ),
                )
            except ValueError as exc:
                last_error = exc
        raise ClaimGenerationError(
            f"模型在 {self._max_attempts} 次尝试后仍未输出有效 Claim：{last_error}"
        )


def _build_context(
    *,
    case: AgentCase,
    bundle: EvidenceBundle,
    fact_sheet: FactSheet,
    semantic: SemanticContextBuildResult,
    skill_selection: SkillSelection,
    skills: Iterable[SkillInfo],
) -> dict[str, Any]:
    facts = (*fact_sheet.confirmed_facts, *fact_sheet.conflicts)
    fact_ids = [fact.fact_id for fact in facts]
    evidence_ids = set(fact_sheet.evidence_refs)
    for fact in facts:
        evidence_ids.update(fact.evidence_refs)
    evidence_by_id = {item.evidence_id: item for item in bundle.items}

    selected_ids = set(skill_selection.selected_skill_ids)
    selected_skills = [
        {
            "name": skill.name,
            "description": skill.description,
            "content": skill.body[:4000],
        }
        for skill in skills
        if skill.name in selected_ids
    ]

    gate_ids = {gate_id for fact in facts for gate_id in fact.gate_ids}
    return {
        "case": {
            "case_id": case.case_id,
            "target_dt": case.target_dt.isoformat(),
            "gate_run_id": case.gate_run_id,
        },
        "facts": [fact.model_dump(mode="json") for fact in facts],
        "conflicts": [fact.model_dump(mode="json") for fact in fact_sheet.conflicts],
        "missing_evidence": list(fact_sheet.missing_evidence),
        "gate_semantics": {
            gate_id: semantic.context.gate_specs[gate_id]
            for gate_id in sorted(gate_ids)
            if gate_id in semantic.context.gate_specs
        },
        "selected_skills": selected_skills,
        "allowed_fact_ids": fact_ids,
        "allowed_evidence_ids": sorted(evidence_ids),
        "evidence_summaries": [
            {
                "evidence_id": evidence_id,
                "type": item.evidence_type.value,
                "subtype": item.subtype,
                "summary": item.summary,
                "dataset_ids": list(item.scope.dataset_ids),
            }
            for evidence_id in sorted(evidence_ids)[:20]
            if (item := evidence_by_id.get(evidence_id)) is not None
        ],
    }
