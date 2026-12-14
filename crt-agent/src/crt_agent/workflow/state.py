"""CRT Agent 在 LangGraph 中使用的单一持久化根状态。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from crt_agent.analysis.cube_probe import CubeProbeMatchResult
from crt_agent.contracts.models import (
    AgentCase,
    AgentRunReport,
    AnalysisClaim,
    CheckRecommendation,
    FactSheet,
    SemanticContext,
    SkillSelection,
    SufficiencyResult,
    ValidationResult,
)
from crt_agent.evidence.models import CollectionStatus, IssueSeverity, SourceStatus
from crt_agent.facts.semantic import MissingGateSemantic
from crt_agent.providers.probe.cube_models import CubeQuery

# 以下值是持久化契约，含义依次为待开始、运行中、已暂停、已完成、失败和已取消。
RunStatus = Literal[
    "pending",
    "running",
    "paused",
    "completed",
    "failed",
    "cancelled",
]

# Probe 单轮状态值；含义依次为空闲、执行中、完成和失败。
ProbeLoopStatus = Literal["idle", "running", "completed", "failed"]
CubeProbeStage = Literal[
    "idle",
    "query_ready",
    "sample_ready",
    "approval_pending",
    "final_ready",
    "completed",
    "failed",
]
CubeProbeApprovalStatus = Literal[
    "none",
    "pending",
    "approved",
    "rejected",
    "regenerate",
]


def _now() -> datetime:
    return datetime.now(UTC)


class StateIssue(BaseModel):
    """附加在某个工作流节点上的结构化警告或错误。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    code: str
    message: str
    node: str
    severity: IssueSeverity
    retryable: bool = False
    evidence_refs: tuple[str, ...] = ()
    occurred_at: datetime = Field(default_factory=_now)


class RunControlState(BaseModel):
    """执行状态及跨节点的暂停/取消控制。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    status: RunStatus = "pending"
    current_node: str | None = None
    last_completed_node: str | None = None
    pause_requested: bool = False
    cancel_requested: bool = False
    terminal_reason: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None


class EvidenceMergeRecord(BaseModel):
    """一次由辅助证据触发、从旧证据包到新证据包的不可变合并记录。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    from_bundle_id: str
    to_bundle_id: str
    source_names: tuple[str, ...]
    probe_execution_ids: tuple[str, ...] = ()
    evidence_delta_count: int
    merged_at: datetime = Field(default_factory=_now)


class EvidenceState(BaseModel):
    """当前证据包的引用、版本和来源覆盖摘要。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    collection_id: str | None = None
    current_bundle_id: str | None = None
    bundle_revision: int = Field(default=0, ge=0)
    bundle_status: CollectionStatus | None = None
    coverage: dict[str, SourceStatus] = Field(default_factory=dict)
    merge_records: tuple[EvidenceMergeRecord, ...] = ()


class SemanticsState(BaseModel):
    """当前语义上下文，以及缺失语义和构建问题。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    context: SemanticContext | None = None
    complete: bool = False
    built_from_bundle_revision: int | None = None
    missing_gate_semantics: tuple[MissingGateSemantic, ...] = ()
    issues: tuple[str, ...] = ()


class FactsState(BaseModel):
    """当前确定性事实清单及其来源证据包。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    sheet: FactSheet | None = None
    revision: int = Field(default=0, ge=0)
    source_bundle_id: str | None = None


class SkillsState(BaseModel):
    """当前诊断技能选择结果及其来源版本。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    selection: SkillSelection | None = None
    revision: int = Field(default=0, ge=0)
    resolved_at_fact_revision: int | None = None
    resolved_at_bundle_revision: int | None = None


class SufficiencyState(BaseModel):
    """当前证据充分性结果，以及作出该判断时使用的事实和证据版本。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    result: SufficiencyResult | None = None
    assessment_round: int = Field(default=0, ge=0, le=2)
    input_fact_revision: int | None = None
    input_bundle_revision: int | None = None


class ProbeState(BaseModel):
    """唯一允许的一轮受控 Probe，以及执行和证据合并记录。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    probe_round: int = Field(default=0, ge=0, le=1)
    status: ProbeLoopStatus = "idle"
    requested_probe_ids: tuple[str, ...] = ()
    completed_probe_ids: tuple[str, ...] = ()
    failed_probe_ids: tuple[str, ...] = ()
    execution_ids: tuple[str, ...] = ()
    merged_bundle_id: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    cube: CubeProbeState | None = None

    @property
    def attempted(self) -> bool:
        """唯一一轮 Probe 是否已经开始。"""

        return self.probe_round > 0


class CubeProbeState(BaseModel):
    """Durable Cube Query lifecycle for one controlled Probe round."""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    capability_id: str
    stage: CubeProbeStage = "idle"
    query: CubeQuery | None = None
    query_hash: str | None = None
    sample_rows: tuple[dict[str, Any], ...] = ()
    sample_annotation: dict[str, Any] = Field(default_factory=dict)
    sample_raw_ref: str | None = None
    sample_match: Literal["unknown", "high", "medium", "low"] = "unknown"
    sample_match_reason: str = ""
    sample_match_result: CubeProbeMatchResult | None = None
    approval_status: CubeProbeApprovalStatus = "none"
    approval_reason: str = ""
    final_raw_ref: str | None = None
    final_evidence_id: str | None = None
    error_message: str | None = None


class AnalysisState(BaseModel):
    """当前候选解释、机械校验结果和有界格式重试状态。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    claims: tuple[AnalysisClaim, ...] = ()
    recommendations: tuple[CheckRecommendation, ...] = ()
    validation: ValidationResult | None = None
    analysis_attempt: int = Field(default=0, ge=0, le=2)
    validation_retry_count: int = Field(default=0, ge=0, le=1)
    input_fact_revision: int | None = None
    input_bundle_revision: int | None = None
    history_case_ids: tuple[str, ...] = ()


class ReportState(BaseModel):
    """报告草稿、对象存储引用和 PostgreSQL 索引状态。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    draft: AgentRunReport | None = None
    render_count: int = 0
    json_ref: str | None = None
    markdown_ref: str | None = None
    object_store_saved: bool = False
    postgres_indexed: bool = False
    run_record_updated: bool = False
    rendered_at: datetime | None = None
    persisted_at: datetime | None = None


class CrtAgentState(BaseModel):
    """一次持久化 Agent 运行唯一拥有的 LangGraph 根状态。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    schema_version: str = "crt-agent-state-v1"
    run_id: str
    case: AgentCase | None = None
    control: RunControlState = Field(default_factory=RunControlState)
    evidence: EvidenceState = Field(default_factory=EvidenceState)
    semantics: SemanticsState = Field(default_factory=SemanticsState)
    facts: FactsState = Field(default_factory=FactsState)
    skills: SkillsState = Field(default_factory=SkillsState)
    sufficiency: SufficiencyState = Field(default_factory=SufficiencyState)
    probes: ProbeState = Field(default_factory=ProbeState)
    analysis: AnalysisState = Field(default_factory=AnalysisState)
    report: ReportState = Field(default_factory=ReportState)
    issues: tuple[StateIssue, ...] = ()
    created_at: datetime = Field(default_factory=_now)
    updated_at: datetime = Field(default_factory=_now)

    @classmethod
    def initial(
        cls,
        *,
        run_id: str,
        case: AgentCase | None = None,
    ) -> CrtAgentState:
        """创建待开始的根状态；节点应整体替换其负责的嵌套子规范。"""

        now = _now()
        return cls(
            run_id=run_id,
            case=case,
            control=RunControlState(started_at=now),
            created_at=now,
            updated_at=now,
        )
