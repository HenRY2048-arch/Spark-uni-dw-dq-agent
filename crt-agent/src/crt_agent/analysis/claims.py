from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from crt_agent.contracts.models import (
    CHECK_TYPES,
    AgentCase,
    AnalysisClaim,
    CheckRecommendation,
    CheckTarget,
    CheckType,
    FactSheet,
    SkillSelection,
)
from crt_agent.evidence.models import EvidenceBundle, EvidenceType
from crt_agent.facts.semantic import SemanticContextBuildResult
from crt_agent.llm.base import (
    LLMAdapter,
    LLMOutputTruncatedError,
)
from crt_agent.memory.tool import HistoryMemoryTool

from .check_targets import (
    CHECK_TYPE_DESCRIPTIONS,
    CHECK_TYPE_LABELS,
    collect_allowed_check_targets,
    render_check_statement,
    validate_check_target,
)
from .json_output import extract_json_object

if TYPE_CHECKING:
    from .skill_registry import SkillInfo

logger = logging.getLogger(__name__)


class ClaimGenerationError(RuntimeError):
    """模型未能生成符合结构要求的候选解释。"""


class ClaimGenerationResult(BaseModel):
    """Model-produced hypotheses and read-only follow-up checks."""

    model_config = ConfigDict(frozen=True)

    claims: tuple[AnalysisClaim, ...] = ()
    recommendations: tuple[CheckRecommendation, ...] = ()
    history_case_ids: tuple[str, ...] = ()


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

    check_type: CheckType
    target: CheckTarget
    rationale: str = Field(min_length=1, max_length=240)
    evidence_refs: list[str] = Field(default_factory=list)
    fact_ids: list[str] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def require_target(self) -> _RecommendationDraft:
        if not self.target.has_target():
            raise ValueError("recommendation target 至少需要包含一个可解析的标识")
        return self


class ClaimGenerator:
    """调用 LLM 生成候选解释，不做门禁判断和事实推导。"""

    def __init__(
        self,
        llm: LLMAdapter,
        *,
        max_attempts: int = 2,
        history_tool: HistoryMemoryTool | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts 必须大于等于 1")
        self._llm = llm
        self._max_attempts = max_attempts
        self._history_tool = history_tool

    async def generate(
        self,
        *,
        case: AgentCase,
        bundle: EvidenceBundle,
        fact_sheet: FactSheet,
        semantic: SemanticContextBuildResult,
        skill_selection: SkillSelection,
        skills: Iterable[SkillInfo] = (),
        run_id: str = "",
    ) -> ClaimGenerationResult:
        if not skill_selection.selected_skill_ids:
            raise ClaimGenerationError("没有选中 Skill，不能生成候选解释")

        allowed_check_targets = collect_allowed_check_targets(bundle, fact_sheet)
        context = _build_context(
            case=case,
            bundle=bundle,
            fact_sheet=fact_sheet,
            semantic=semantic,
            skill_selection=skill_selection,
            skills=skills,
            allowed_check_targets=allowed_check_targets,
        )
        system = (
            "背景：这是一个批流一体数仓诊断场景。"
            "上游业务事件经 Kafka 进入数仓，经过 ODS、DIM、DWD、DWS 和语义层，"
            "由 Gate/Verify 判断数据是否可信。"
            "数仓分层与证据角色：ODS 保存接入数据，DIM 提供维表，DWD 做明细清洗与关联，"
            "DWS/语义层提供指标和对账对象；Airflow 调度批任务，Spark 执行流批作业；"
            "血缘分为计划血缘和实际观测血缘；Probe 只能通过受控只读查询获取有限样本。"
            "你正在分析一次 Gate run 的结果，需要基于 Gate 权威结果、Gate 语义、"
            "FactSheet 已确认事实、运行证据、血缘和已授权 Probe 事实，解释数仓链路内部发生了什么、"
            "哪些环节有证据支持、还缺什么证据。"
            "Gate 结果是权威，不要重算或推翻；运行证据和血缘用于支持或反驳候选解释，"
            "历史案例只作类比，Probe 结果只代表受控样本。"
            "诊断对象是数仓链路及其可观测的处理结果，不推断上游业务来源为何产生异常数据，"
            "也不以数据源异常类型代替链路诊断；证据不足时就标记证据不足，不强行归因。"
            "全程只读，不建议修复、重跑、补数或回滚。"
            "具体组件名、Dataset 名和指标名以输入事实与证据为准，不要补造环境中不存在的对象。"
            "你是数仓诊断分析器。"
            "FactSheet 中的内容是已确认事实，不能改写或新增。"
            "你只能输出候选解释或评估，不能声称已确认根因。"
            "所有 evidence_refs 和 fact_ids 必须来自输入。"
            "recommendations 只能选择已定义的只读 check_type，不能自由编写执行动作，"
            "也不能输出 statement 字段。"
            "每条 recommendation 必须包含 check_type、target、rationale、evidence_refs、"
            "fact_ids 和 limitations。"
            "target 只能使用 allowed_check_targets 中出现的标识，且至少填写一个字段。"
            "如果输入中存在 probe_result、probe_distribution、probe_semantic_match 或 probe_approval 事实，"
            "必须优先纳入解释，不得建议重复执行已经完成的 Probe 检查。"
            "面向不熟悉物理表字段的读者，claim.statement 和 recommendation.rationale "
            "使用业务语言，不要机械复制原始字段名、英文缩写或长 ID；"
            "但 target 中必须保留 allowed_check_targets 给出的可解析标识，不要编造。"
            "首次出现“未配对消费记录”“实际血缘”等专业术语时，必须在同一句中用通俗中文解释。"
            "先输出事实评估，再输出候选假设；建议只能针对现有 Probe 仍无法回答的剩余不确定性。"
            "只输出一个 JSON 对象，不得输出 Markdown 代码块、前后说明或推理过程。"
            "顶层字段必须且仅可为 claims 和 recommendations。"
            "claims 最多 3 条，recommendations 最多 3 条；"
            "claim.statement 和 recommendation.rationale 各最多 240 个字符。"
            "claims 和 recommendations 必须是数组，并严格遵循 response_contract.example。"
        )
        history_tool = self._history_tool
        use_tools = history_tool is not None
        if use_tools:
            system += (
                "可选工具 search_history_cases 只用于召回历史案例。"
                "仅当当前事实仍留下多个合理解释，或历史经验可能避免重复无效检查时调用。"
                "历史案例只是类比，不是当前 Evidence 或 Fact；"
                "不得把 history case ID 放入 evidence_refs 或 fact_ids。"
            )
        user_payload = json.dumps(context, ensure_ascii=False, sort_keys=True)
        last_error: Exception | None = None
        output_budget = 2400
        used_history_ids: set[str] = set()
        contract_hash = _single_contract_hash(bundle)

        async def execute_history_tool(name: str, arguments: dict[str, Any]) -> object:
            if history_tool is None or name != history_tool.definition.name:
                return {"error": f"Unknown tool: {name}"}
            result = history_tool.search(
                arguments,
                case=case,
                fact_sheet=fact_sheet,
                contract_hash=contract_hash,
                using_run_id=run_id or case.case_id,
            )
            cases = result.get("cases")
            if isinstance(cases, list):
                for item in cases:
                    if isinstance(item, dict) and isinstance(item.get("history_case_id"), str):
                        used_history_ids.add(item["history_case_id"])
            return result

        for attempt in range(1, self._max_attempts + 1):
            feedback = ""
            if last_error is not None:
                feedback = f"\n上次输出无效，请修正：{last_error}"
            try:
                if use_tools:
                    assert history_tool is not None
                    try:
                        text, _, _ = await self._llm.complete_with_tools(
                            system,
                            user_payload + feedback,
                            (history_tool.definition,),
                            execute_history_tool,
                            max_tokens=output_budget,
                        )
                    except Exception as exc:
                        # History is an optional tool. Provider-specific tool-call
                        # incompatibility must not prevent the normal analysis path.
                        logger.warning(
                            "Historical memory tool call failed; falling back to normal "
                            "analysis: %s",
                            exc,
                        )
                        use_tools = False
                        text, _, _ = await self._llm.complete(
                            system,
                            user_payload + feedback,
                            max_tokens=output_budget,
                            json_mode=True,
                        )
                else:
                    text, _, _ = await self._llm.complete(
                        system,
                        user_payload + feedback,
                        max_tokens=output_budget,
                        json_mode=True,
                    )
                payload = extract_json_object(text)
                raw_claims = payload.get("claims")
                if not isinstance(raw_claims, list):
                    raise ValueError("claims 必须是数组")
                raw_recommendations = payload.get("recommendations", [])
                if not isinstance(raw_recommendations, list):
                    raise ValueError("recommendations 必须是数组")
                if len(raw_claims) > 3:
                    raise ValueError("claims 最多允许 3 条")
                if len(raw_recommendations) > 3:
                    raise ValueError("recommendations 最多允许 3 条")
                claim_drafts = [_ClaimDraft.model_validate(item) for item in raw_claims]
                recommendation_drafts = [
                    _RecommendationDraft.model_validate(item) for item in raw_recommendations
                ]
                if any(len(draft.statement) > 240 for draft in claim_drafts):
                    raise ValueError("claim statement 最多允许 240 个字符")
                for draft in recommendation_drafts:
                    target_errors = validate_check_target(
                        draft.target,
                        allowed_check_targets,
                    )
                    if target_errors:
                        raise ValueError("；".join(target_errors))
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
                            check_type=draft.check_type,
                            target=draft.target,
                            rationale=draft.rationale,
                            statement=render_check_statement(
                                draft.check_type,
                                draft.target,
                                draft.rationale,
                            ),
                            evidence_refs=tuple(draft.evidence_refs),
                            fact_ids=tuple(draft.fact_ids),
                            limitations=tuple(draft.limitations),
                        )
                        for draft in recommendation_drafts
                    ),
                    history_case_ids=tuple(sorted(used_history_ids)),
                )
            except LLMOutputTruncatedError as exc:
                last_error = exc
                output_budget = min(output_budget * 2, 4096)
            except ValueError as exc:
                last_error = exc
        raise ClaimGenerationError(
            f"模型在 {self._max_attempts} 次尝试后仍未输出有效 Claim：{last_error}"
        )


def _single_contract_hash(bundle: EvidenceBundle) -> str | None:
    hashes = {
        item.contract_hash for item in bundle.items_of_type(EvidenceType.GATE) if item.contract_hash
    }
    return next(iter(hashes)) if len(hashes) == 1 else None


def _build_context(
    *,
    case: AgentCase,
    bundle: EvidenceBundle,
    fact_sheet: FactSheet,
    semantic: SemanticContextBuildResult,
    skill_selection: SkillSelection,
    skills: Iterable[SkillInfo],
    allowed_check_targets: CheckTarget,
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
        "probe_facts": [
            fact.model_dump(mode="json")
            for fact in facts
            if fact.fact_type
            in {
                "probe_result",
                "probe_distribution",
                "probe_semantic_match",
                "probe_approval",
            }
        ],
        "glossary": {
            "未配对消费记录": ("用户离开内容时，没有找到该用户在同一会话中更早进入该内容的记录"),
            "实际血缘": "本次任务实际读取和写出了哪些数据",
            "数据可信检查": "判断目标日数据是否可以继续供下游使用的规则检查",
        },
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
        "allowed_check_targets": allowed_check_targets.model_dump(mode="json"),
        "response_contract": _claim_response_contract(),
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


def _claim_response_contract() -> dict[str, Any]:
    """Return the exact JSON contract expected from the claim generator."""

    return {
        "top_level_fields": ["claims", "recommendations"],
        "max_claims": 3,
        "max_recommendations": 3,
        "max_statement_chars": 240,
        "max_rationale_chars": 240,
        "allowed_claim_kinds": ["hypothesis", "assessment"],
        "allowed_check_types": list(CHECK_TYPES),
        "check_type_descriptions": CHECK_TYPE_LABELS,
        "check_type_guidance": CHECK_TYPE_DESCRIPTIONS,
        "check_target_fields": [
            "gate_ids",
            "dataset_ids",
            "metric_ids",
            "component_ids",
            "window_names",
        ],
        "claim_fields": [
            "kind",
            "statement",
            "evidence_refs",
            "fact_ids",
            "limitations",
            "confidence",
        ],
        "recommendation_fields": [
            "check_type",
            "target",
            "rationale",
            "evidence_refs",
            "fact_ids",
            "limitations",
        ],
        "example": {
            "claims": [
                {
                    "kind": "hypothesis",
                    "statement": "可能是主事件中的 enter_item 在进入 ODS 前缺失",
                    "evidence_refs": ["ev-gate-example"],
                    "fact_ids": ["fact-example"],
                    "limitations": ["仍需结合运行状态排除作业失败"],
                    "confidence": 0.6,
                }
            ],
            "recommendations": [
                {
                    "check_type": "inspect_record",
                    "target": {"gate_ids": ["IV-1-03"]},
                    "rationale": "核对 orphan leave 的会话键分布",
                    "evidence_refs": ["ev-gate-example"],
                    "fact_ids": ["fact-example"],
                    "limitations": [],
                }
            ],
        },
    }
