"""GateProvider 接收的请求、中间数据和最终结果。"""

from __future__ import annotations

from pydantic import BaseModel, Field

from crt_agent.providers.common import (
    EvidenceIssue,
    IntegrityAssessment,
)

from .manifest_models import GateManifestRecord, PartitionStatusRecord
from .models import GateReportArtifact, GateStatus

GateIntegrity = IntegrityAssessment


class GateEvidenceRequest(BaseModel):
    """说明这次要分析哪次 Gate 运行、哪一天的数据。"""

    case_id: str
    target_dt: str
    gate_run_id: str
    focus_finding_ids: list[str] = Field(default_factory=list)
    include_partition_status: bool = True


class GateSourceBundle(BaseModel):
    """实际读取到的 Gate 报告、运行清单和表状态。"""

    report: GateReportArtifact | None = None
    manifest: list[GateManifestRecord] = Field(default_factory=list)
    partition_status: list[PartitionStatusRecord] = Field(default_factory=list)
    issues: list[EvidenceIssue] = Field(default_factory=list)


class DatasetReference(BaseModel):
    """把一条 Gate 结果对应到主表和受影响表。"""

    primary_dataset_id: str | None = None
    affected_dataset_ids: list[str] = Field(default_factory=list)
    unresolved_aliases: list[str] = Field(default_factory=list)


class GateFindingEvidence(BaseModel):
    """整理好的一条 Gate 结果，供后续证据流程使用。"""

    gate_id: str
    gate_class: str
    level: int
    status: GateStatus
    action: str
    metric_value: float | None = None
    threshold: str
    detail: str
    table: str
    primary_dataset_id: str | None = None
    affected_dataset_ids: list[str] = Field(default_factory=list)
    run_id: str
    dt: str
    policy_version: str
    contract_hash: str
    input_fingerprint: str
    raw_refs: list[str] = Field(default_factory=list)
    issues: list[EvidenceIssue] = Field(default_factory=list)


class GateEvidenceResult(BaseModel):
    """一次 Gate 证据构建的全部结果。"""

    request: GateEvidenceRequest
    integrity: GateIntegrity
    findings: list[GateFindingEvidence] = Field(default_factory=list)
    issues: list[EvidenceIssue] = Field(default_factory=list)
    source_refs: dict[str, str] = Field(default_factory=dict)
    limitations: list[str] = Field(default_factory=list)
