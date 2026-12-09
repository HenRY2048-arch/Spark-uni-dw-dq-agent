"""证据采集层共用的数据模型。

这里定义的是“采集层看到了一条什么证据”，不是 Agent 对问题的解释。
Provider 读取外部系统，Collector 把这些结果整理成同一套对象，后续 Fact 层
只依赖这里的模型，不再直接依赖 Gate、Airflow 或 Trino 的原始结构。
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class EvidenceType(StrEnum):
    """项目约定的六类证据。"""

    GATE = "gate"
    RUNTIME = "runtime"
    LINEAGE = "lineage"
    SEMANTIC = "semantic"
    PROBE = "probe"
    HISTORY = "history"


class EvidenceAuthority(StrEnum):
    """证据回答哪一类问题。

    这个字段不代表谁“更高级”。它用于防止把设计依赖、运行事实和业务口径
    混成同一个结论来源。
    """

    GATE_AUTHORITATIVE = "gate_authoritative"
    RUNTIME_OBSERVED = "runtime_observed"
    PLANNED_DESIGN = "planned_design"
    SEMANTIC_CONTRACT = "semantic_contract"
    PROBE_RAW = "probe_raw"
    HISTORY_REFERENCE = "history_reference"


class SourceStatus(StrEnum):
    """一个证据来源在本次采集中的状态。"""

    COMPLETE = "complete"
    PARTIAL = "partial"
    MISSING = "missing"
    SKIPPED = "skipped"
    INVALID = "invalid"


class CollectionStatus(StrEnum):
    """整份 EvidenceBundle 的采集状态。"""

    COMPLETE = "complete"
    PARTIAL = "partial"
    EMPTY = "empty"
    INVALID = "invalid"


class IssueSeverity(StrEnum):
    """采集问题的严重程度。"""

    WARNING = "warning"
    ERROR = "error"


class QualityWindow(BaseModel):
    """一项质量证据适用的事件时间窗口或处理窗口。"""

    model_config = ConfigDict(frozen=True)

    name: str
    start: datetime
    end: datetime
    kind: Literal["event_time", "processing_time"] = "event_time"


class EvidenceScope(BaseModel):
    """说明这条证据属于哪个 Case、运行范围和时间范围。"""

    model_config = ConfigDict(frozen=True)

    case_id: str
    dt: str | None = None
    run_ids: dict[str, str] = Field(default_factory=dict)
    windows: tuple[QualityWindow, ...] = ()
    dataset_ids: tuple[str, ...] = ()
    component_ids: tuple[str, ...] = ()


class CollectionIssue(BaseModel):
    """采集、校验或归一化时发现的问题。"""

    model_config = ConfigDict(frozen=True)

    code: str
    message: str
    severity: IssueSeverity
    source: str
    evidence_type: EvidenceType | None = None
    item_id: str | None = None


def make_evidence_id(
    evidence_type: EvidenceType,
    source_key: str,
) -> str:
    """根据稳定来源键生成可重试的证据 ID。

    同一个来源在重新采集时应得到同一个 ID。Probe 每次执行属于新的观察，
    因此 Probe 的来源键中必须包含本次 execution ID。
    """

    material = f"{evidence_type.value}\x1f{source_key}".encode()
    digest = hashlib.sha256(material).hexdigest()[:24]
    return f"ev-{evidence_type.value}-{digest}"


class EvidenceItem(BaseModel):
    """一条可追溯的统一证据。

    `payload` 保留该来源的结构化内容；公共字段负责描述来源、权威类型、
    时间范围和原始引用。上层不需要了解 provider 原对象的全部细节。
    """

    model_config = ConfigDict(frozen=True)

    evidence_id: str
    evidence_type: EvidenceType
    subtype: str
    authority: EvidenceAuthority
    source_system: str
    source_key: str
    summary: str
    payload: dict[str, Any]
    scope: EvidenceScope
    raw_refs: tuple[str, ...] = ()
    observed_at: datetime | None = None
    collected_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    schema_version: str = "evidence-v1"
    contract_hash: str | None = None
    issues: tuple[CollectionIssue, ...] = ()
    related_evidence_ids: tuple[str, ...] = ()

    @classmethod
    def build(
        cls,
        *,
        evidence_type: EvidenceType,
        subtype: str,
        authority: EvidenceAuthority,
        source_system: str,
        source_key: str,
        summary: str,
        payload: dict[str, Any],
        scope: EvidenceScope,
        raw_refs: tuple[str, ...] = (),
        observed_at: datetime | None = None,
        contract_hash: str | None = None,
        issues: tuple[CollectionIssue, ...] = (),
        related_evidence_ids: tuple[str, ...] = (),
    ) -> EvidenceItem:
        """由各类 Provider 使用，避免每个 Provider 自行拼接 Evidence ID。"""

        return cls(
            evidence_id=make_evidence_id(evidence_type, source_key),
            evidence_type=evidence_type,
            subtype=subtype,
            authority=authority,
            source_system=source_system,
            source_key=source_key,
            summary=summary,
            payload=payload,
            scope=scope,
            raw_refs=raw_refs,
            observed_at=observed_at,
            contract_hash=contract_hash,
            issues=issues,
            related_evidence_ids=related_evidence_ids,
        )


class EvidenceCoverage(BaseModel):
    """一个来源在本次采集中的覆盖情况。"""

    model_config = ConfigDict(frozen=True)

    source_name: str
    evidence_type: EvidenceType
    required: bool
    status: SourceStatus
    item_count: int
    reason: str = ""


class ProbeCollectionRequest(BaseModel):
    """一次 Bundle 中请求执行的预注册 Probe。"""

    model_config = ConfigDict(frozen=True)

    probe_id: str
    gate_id: str | None = None
    max_rows: int | None = None


class EvidenceCollectionRequest(BaseModel):
    """一次证据采集需要知道的运行上下文。"""

    model_config = ConfigDict(frozen=True)

    case_id: str
    collection_id: str
    pipeline_run_id: str | None = None
    target_dt: str | None = None
    gate_run_id: str | None = None
    focus_finding_ids: tuple[str, ...] = ()
    include_partition_status: bool = True

    airflow_dag_id: str | None = None
    airflow_run_id: str | None = None
    spark_application_ids: tuple[str, ...] = ()
    generator_manifest_path: str | None = None

    planned_lineage_path: str | None = None
    observed_lineage_path: str | None = None

    gate_semantic_directory: str | None = None
    metric_dictionary_enabled: bool = True

    probe_requests: tuple[ProbeCollectionRequest, ...] = ()
    history_paths: tuple[str, ...] = ()
    include_airflow_task_logs: bool = False
    stream_windows: tuple[QualityWindow, ...] = ()

    required_evidence_types: tuple[EvidenceType, ...] = (
        EvidenceType.GATE,
        EvidenceType.RUNTIME,
        EvidenceType.LINEAGE,
        EvidenceType.SEMANTIC,
    )
    optional_evidence_types: tuple[EvidenceType, ...] = (
        EvidenceType.PROBE,
        EvidenceType.HISTORY,
    )


class EvidenceBundle(BaseModel):
    """一次采集得到的一组证据。

    Bundle 是一个版本化快照。后续执行 Probe 时，应基于旧 Bundle 合并新证据，
    形成新 Bundle，而不是原地修改已经保存的证据。
    """

    model_config = ConfigDict(frozen=True)

    bundle_id: str
    case_id: str
    collection_id: str
    status: CollectionStatus
    items: tuple[EvidenceItem, ...]
    coverage: tuple[EvidenceCoverage, ...]
    issues: tuple[CollectionIssue, ...]
    artifact_refs: dict[str, str] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    schema_version: str = "evidence-bundle-v1"

    def items_of_type(self, evidence_type: EvidenceType) -> tuple[EvidenceItem, ...]:
        """按证据类型筛选，后续 Fact 层会频繁使用。"""

        return tuple(item for item in self.items if item.evidence_type == evidence_type)

    def coverage_for(self, evidence_type: EvidenceType) -> tuple[EvidenceCoverage, ...]:
        """返回某一类证据的逐来源覆盖状态。"""

        return tuple(row for row in self.coverage if row.evidence_type == evidence_type)
