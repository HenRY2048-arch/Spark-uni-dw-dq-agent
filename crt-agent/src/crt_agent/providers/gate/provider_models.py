"""GateProvider 的请求、中间结果与最终证据类型。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

from .manifest_models import GateManifestRecord, PartitionStatusRecord
from .models import GateReportArtifact, GateStatus

IssueSeverity = Literal["warning", "error"]
IntegrityStatus = Literal["complete", "partial", "invalid", "not_found"]


class GateEvidenceRequest(BaseModel):
    """一次 Gate 证据构建请求。"""

    case_id: str
    target_dt: str
    gate_run_id: str
    focus_finding_ids: list[str] = Field(default_factory=list)
    include_partition_status: bool = True


class EvidenceIssue(BaseModel):
    """证据读取、校验或对齐过程中发现的问题。"""

    code: str
    message: str
    severity: IssueSeverity
    source: str
    gate_id: str | None = None


class GateSourceBundle(BaseModel):
    """GateProvider 实际读取到的三类来源。"""

    report: GateReportArtifact | None = None
    manifest: list[GateManifestRecord] = Field(default_factory=list)
    partition_status: list[PartitionStatusRecord] = Field(default_factory=list)
    issues: list[EvidenceIssue] = Field(default_factory=list)


class DatasetReference(BaseModel):
    """一条 Gate Finding 对应的主表与影响表。"""

    primary_dataset_id: str | None = None
    affected_dataset_ids: list[str] = Field(default_factory=list)
    unresolved_aliases: list[str] = Field(default_factory=list)


class GateFindingEvidence(BaseModel):
    """GateProvider 输出的一条 Gate 证据。"""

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
    contract_hash: str
    input_fingerprint: str
    raw_refs: list[str] = Field(default_factory=list)
    issues: list[EvidenceIssue] = Field(default_factory=list)


class GateIntegrity(BaseModel):
    """本次 Gate 证据链的完整性结论。"""

    status: IntegrityStatus
    reasons: list[str] = Field(default_factory=list)


class GateEvidenceResult(BaseModel):
    """GateProvider 的最终输出。"""

    request: GateEvidenceRequest
    integrity: GateIntegrity
    findings: list[GateFindingEvidence] = Field(default_factory=list)
    issues: list[EvidenceIssue] = Field(default_factory=list)
    source_refs: dict[str, str] = Field(default_factory=dict)
    limitations: list[str] = Field(default_factory=list)
