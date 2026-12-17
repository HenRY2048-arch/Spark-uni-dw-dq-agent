"""CRT Agent 核心业务对象。

这些对象负责在核心流程中传递业务结果，不包含节点逻辑和外部系统调用。
"""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime
from typing import Any, Literal, TypeAlias

from pydantic import BaseModel, ConfigDict, Field

from crt_agent.evidence.models import EvidenceType, QualityWindow


def _new_id(prefix: str) -> str:
    """生成便于阅读的短业务标识。"""

    return f"{prefix}-{uuid.uuid4().hex[:16]}"


class AgentCase(BaseModel):
    """分析单：固定一次 Agent 分析的范围和关联运行，不记录执行进度。"""

    model_config = ConfigDict(frozen=True)

    case_id: str = Field(default_factory=lambda: _new_id("case"))
    trigger_type: str
    target_dt: date
    gate_run_id: str
    pipeline_run_id: str | None = None
    airflow_dag_id: str | None = None
    airflow_run_id: str | None = None
    spark_application_ids: tuple[str, ...] = ()
    generator_manifest_path: str | None = None
    include_airflow_task_logs: bool = False
    stream_windows: tuple[QualityWindow, ...] = ()
    focus_finding_ids: tuple[str, ...] = ()
    requested_by: str = "system"
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class SemanticContext(BaseModel):
    """语义上下文：提供 Gate 和指标定义的查询视图。"""

    model_config = ConfigDict(frozen=True)

    gate_specs: dict[str, dict[str, Any]] = Field(default_factory=dict)
    metrics: dict[str, dict[str, Any]] = Field(default_factory=dict)
    source_evidence_ids: tuple[str, ...] = ()

    def gate(self, gate_id: str) -> dict[str, Any] | None:
        """按 Gate ID 查询规则说明。"""

        return self.gate_specs.get(gate_id)

    def metric(self, metric_id: str) -> dict[str, Any] | None:
        """按指标 ID 查询指标定义。"""

        return self.metrics.get(metric_id)


class Fact(BaseModel):
    """单条确定性事实，或两条事实无法同时成立时形成的冲突事实。"""

    model_config = ConfigDict(frozen=True)

    fact_id: str = Field(default_factory=lambda: _new_id("fact"))
    fact_type: str
    statement: str
    evidence_refs: tuple[str, ...]
    related_fact_ids: tuple[str, ...] = ()
    dt: str | None = None
    gate_ids: tuple[str, ...] = ()
    metric_ids: tuple[str, ...] = ()
    dataset_ids: tuple[str, ...] = ()
    component_ids: tuple[str, ...] = ()
    window_names: tuple[str, ...] = ()
    payload: dict[str, Any] = Field(default_factory=dict)


class FactSheet(BaseModel):
    """事实清单：汇总确定事实、冲突和缺失证据。"""

    model_config = ConfigDict(frozen=True)

    confirmed_facts: tuple[Fact, ...] = ()
    conflicts: tuple[Fact, ...] = ()
    missing_evidence: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()
    generated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class SkillSelection(BaseModel):
    """诊断技能选择结果。"""

    model_config = ConfigDict(frozen=True)

    selected_skill_ids: tuple[str, ...] = ()
    required_evidence_types: tuple[EvidenceType, ...] = ()
    optional_evidence_types: tuple[EvidenceType, ...] = ()
    forbidden_evidence_types: tuple[EvidenceType, ...] = ()
    allowed_probe_ids: tuple[str, ...] = ()
    reason: str = ""


class SufficiencyResult(BaseModel):
    """证据充分性结果：决定事实报告、Probe 或分析路线。"""

    model_config = ConfigDict(frozen=True)

    route: Literal["facts_only", "needs_probe", "analysis_ready", "stop"]
    missing_evidence: tuple[str, ...] = ()
    candidate_probe_ids: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()
    reason: str = ""


class AnalysisClaim(BaseModel):
    """候选解释：必须引用证据，并且不能写成已确认事实。"""

    model_config = ConfigDict(frozen=True)

    claim_id: str = Field(default_factory=lambda: _new_id("claim"))
    kind: Literal["hypothesis", "assessment"]
    statement: str
    evidence_refs: tuple[str, ...]
    fact_ids: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)


CheckType: TypeAlias = Literal[
    "inspect_record",
    "compare_values",
    "inspect_event_chain",
    "inspect_lineage",
    "inspect_runtime_status",
]

CHECK_TYPES: tuple[CheckType, ...] = (
    "inspect_record",
    "compare_values",
    "inspect_event_chain",
    "inspect_lineage",
    "inspect_runtime_status",
)


class CheckTarget(BaseModel):
    """Structured scope for a bounded read-only check recommendation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    gate_ids: tuple[str, ...] = ()
    dataset_ids: tuple[str, ...] = ()
    metric_ids: tuple[str, ...] = ()
    component_ids: tuple[str, ...] = ()
    window_names: tuple[str, ...] = ()

    def has_target(self) -> bool:
        """Return whether at least one structured target identifier is present."""

        return any(
            (
                self.gate_ids,
                self.dataset_ids,
                self.metric_ids,
                self.component_ids,
                self.window_names,
            )
        )


class CheckRecommendation(BaseModel):
    """A bounded read-only follow-up with a closed, structured action type."""

    model_config = ConfigDict(frozen=True)

    recommendation_id: str = Field(default_factory=lambda: _new_id("recommendation"))
    check_type: CheckType | None = None
    target: CheckTarget = Field(default_factory=CheckTarget)
    rationale: str = ""
    statement: str
    evidence_refs: tuple[str, ...]
    fact_ids: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()


class ValidationResult(BaseModel):
    """机械校验结果：只检查格式、引用和权限，不判断推理质量。"""

    model_config = ConfigDict(frozen=True)

    passed: bool
    errors: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    invalid_item_ids: tuple[str, ...] = ()
    evidence_refs_checked: tuple[str, ...] = ()
    dataset_ids_checked: tuple[str, ...] = ()
    actions_checked: tuple[str, ...] = ()
    validated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class AgentRunReport(BaseModel):
    """最终报告：事实降级路径和完整分析路径共用同一结构。"""

    model_config = ConfigDict(frozen=True)

    report_id: str = Field(default_factory=lambda: _new_id("report"))
    report_type: Literal["facts_only", "analysis", "partial", "failed"]
    authority: Literal[
        "facts_only",
        "facts_and_hypotheses",
        "system_diagnostic",
    ]
    case: AgentCase
    bundle_id: str
    fact_sheet: FactSheet
    skill_selection: SkillSelection | None = None
    sufficiency: SufficiencyResult
    analysis_claims: tuple[AnalysisClaim, ...] = ()
    check_recommendations: tuple[CheckRecommendation, ...] = ()
    validation_result: ValidationResult | None = None
    limitations: tuple[str, ...] = ()
    errors: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()
    history_case_ids: tuple[str, ...] = ()
    contract_hash: str | None = None
    generated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    schema_version: str = "agent-run-report-v1"
