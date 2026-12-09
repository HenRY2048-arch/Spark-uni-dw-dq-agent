"""把 planned lineage 和 OpenLineage observed lineage 接入统一证据层。"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from crt_agent.providers.lineage import (
    OpenLineageDataset,
    OpenLineageEventRecord,
    OpenLineageObservedLineageReader,
    PlannedLineageArtifact,
    PlannedLineageReader,
)

from ..models import (
    CollectionIssue,
    EvidenceAuthority,
    EvidenceCollectionRequest,
    EvidenceItem,
    EvidenceType,
    IssueSeverity,
)
from ..source import EvidenceSource, SourceEvidence
from .common import collection_issue, scope_for


class LineageEvidenceSource(EvidenceSource):
    """同时采集设计血缘和 OpenLineage 运行血缘。

    planned lineage 只表示设计依赖，OpenLineage RunEvent 只表示本次实际运行。
    两者不能互相替代，但可以使用同一个 canonical Dataset ID。
    """

    def __init__(
        self,
        *,
        planned_reader: PlannedLineageReader | None = None,
        observed_reader: OpenLineageObservedLineageReader | None = None,
    ) -> None:
        self._planned_reader = planned_reader or PlannedLineageReader()
        self._observed_reader = observed_reader or OpenLineageObservedLineageReader()

    @property
    def source_name(self) -> str:
        return "lineage"

    @property
    def evidence_type(self) -> EvidenceType:
        return EvidenceType.LINEAGE

    async def collect(self, request: EvidenceCollectionRequest) -> SourceEvidence:
        items: list[EvidenceItem] = []
        issues: list[CollectionIssue] = []
        alias_map: dict[str, str] = {}

        if request.planned_lineage_path is not None:
            try:
                artifact = await self._planned_reader.read(request.planned_lineage_path)
                items.append(self._planned_item(request, artifact))
                alias_map = _dataset_alias_map(artifact)
            except Exception as exc:
                issues.append(
                    collection_issue(
                        "PLANNED_LINEAGE_READ_FAILED",
                        self.source_name,
                        f"planned lineage 读取失败：{exc}",
                        self.evidence_type,
                        severity=IssueSeverity.ERROR,
                    )
                )
        else:
            issues.append(
                collection_issue(
                    "PLANNED_LINEAGE_NOT_CONFIGURED",
                    self.source_name,
                    "没有配置 planned lineage 文件",
                    self.evidence_type,
                    severity=IssueSeverity.ERROR,
                )
            )

        if request.observed_lineage_path is not None:
            try:
                observed_items, observed_issues = await self._collect_observed(
                    request,
                    alias_map,
                )
                items.extend(observed_items)
                issues.extend(observed_issues)
            except Exception as exc:
                issues.append(
                    collection_issue(
                        "OBSERVED_LINEAGE_READ_FAILED",
                        self.source_name,
                        f"OpenLineage observed lineage 读取失败：{exc}",
                        self.evidence_type,
                        severity=IssueSeverity.ERROR,
                    )
                )
        else:
            issues.append(
                collection_issue(
                    "OBSERVED_LINEAGE_NOT_CONFIGURED",
                    self.source_name,
                    "没有配置 OpenLineage observed lineage 目录",
                    self.evidence_type,
                )
            )

        return SourceEvidence(
            source_name=self.source_name,
            evidence_type=self.evidence_type,
            items=tuple(items),
            issues=tuple(issues),
        )

    def _planned_item(
        self,
        request: EvidenceCollectionRequest,
        artifact: PlannedLineageArtifact,
    ) -> EvidenceItem:
        path = request.planned_lineage_path
        assert path is not None
        payload = artifact.model_dump(mode="json")
        return EvidenceItem.build(
            evidence_type=self.evidence_type,
            subtype="planned",
            authority=EvidenceAuthority.PLANNED_DESIGN,
            source_system="crt-planned-lineage",
            source_key=f"{path}:{artifact.schema_version}:{_payload_digest(payload)}",
            summary=(
                f"planned lineage 包含 {len(artifact.datasets)} 个 Dataset、"
                f"{sum(len(edges) for edges in artifact.edges.values())} 条依赖"
            ),
            payload=payload,
            scope=scope_for(
                request,
                run_ids={"pipeline": request.pipeline_run_id} if request.pipeline_run_id else {},
                dataset_ids=tuple(sorted(artifact.datasets)),
            ),
            raw_refs=(path,),
        )

    async def _collect_observed(
        self,
        request: EvidenceCollectionRequest,
        alias_map: dict[str, str],
    ) -> tuple[list[EvidenceItem], list[CollectionIssue]]:
        path = request.observed_lineage_path
        assert path is not None
        result = await self._observed_reader.read(path)
        issues: list[CollectionIssue] = []

        pipeline_id = _resolve_pipeline_id(
            request,
            path,
            tuple(status.pipeline_run_id for status in result.statuses),
        )
        if not result.statuses:
            issues.append(
                collection_issue(
                    "OBSERVED_LINEAGE_STATUS_MISSING",
                    self.source_name,
                    "没有找到 CRT observed lineage status.json",
                    self.evidence_type,
                )
            )
        if not result.events:
            issues.append(
                collection_issue(
                    "OBSERVED_LINEAGE_EVENTS_EMPTY",
                    self.source_name,
                    "OpenLineage 生产端没有写出 RunEvent",
                    self.evidence_type,
                )
            )

        items: list[EvidenceItem] = []
        for status in result.statuses:
            expected_stop = status.state == "stopped" and status.long_running
            if status.state != "completed" and not expected_stop:
                issues.append(
                    collection_issue(
                        "OBSERVED_LINEAGE_PRODUCER_INCOMPLETE",
                        self.source_name,
                        (
                            f"OpenLineage 生产端 {status.component} 状态为 "
                            f"{status.state}，application={status.spark_application_id}"
                        ),
                        self.evidence_type,
                    )
                )
            if pipeline_id is not None and status.pipeline_run_id != pipeline_id:
                issues.append(
                    collection_issue(
                        "OBSERVED_LINEAGE_PIPELINE_MISMATCH",
                        self.source_name,
                        (
                            f"status pipeline_run_id={status.pipeline_run_id!r}，"
                            f"请求为 {pipeline_id!r}"
                        ),
                        self.evidence_type,
                        severity=IssueSeverity.ERROR,
                    )
                )
            items.append(
                EvidenceItem.build(
                    evidence_type=self.evidence_type,
                    subtype="producer_status",
                    authority=EvidenceAuthority.RUNTIME_OBSERVED,
                    source_system="crt-openlineage-producer",
                    source_key=(
                        f"{status.pipeline_run_id}:{status.component}:"
                        f"{status.spark_application_id}:{status.state}"
                    ),
                    summary=(
                        f"OpenLineage 生产端 {status.component} "
                        f"状态={status.state}，application={status.spark_application_id}"
                    ),
                    payload=status.model_dump(mode="json"),
                    scope=scope_for(
                        request,
                        run_ids=(
                            {"pipeline": status.pipeline_run_id} if status.pipeline_run_id else {}
                        ),
                        component_ids=(status.component,),
                    ),
                    raw_refs=(path,),
                    observed_at=status.updated_at,
                )
            )

        unresolved: set[str] = set()
        for record in result.events:
            observed_item, unresolved_names = _openlineage_item(
                request,
                record,
                alias_map,
                pipeline_id,
            )
            items.append(observed_item)
            unresolved.update(unresolved_names)
        if unresolved:
            issues.append(
                collection_issue(
                    "OBSERVED_DATASET_UNRESOLVED",
                    self.source_name,
                    "以下 OpenLineage Dataset 未映射到 planned canonical ID："
                    + ", ".join(sorted(unresolved)),
                    self.evidence_type,
                )
            )

        return items, issues


def _openlineage_item(
    request: EvidenceCollectionRequest,
    record: OpenLineageEventRecord,
    alias_map: dict[str, str],
    pipeline_id: str | None,
) -> tuple[EvidenceItem, set[str]]:
    event = record.event
    unresolved: set[str] = set()

    input_ids = tuple(
        _canonical_dataset(dataset, alias_map, unresolved) for dataset in event.inputs
    )
    output_ids = tuple(
        _canonical_dataset(dataset, alias_map, unresolved) for dataset in event.outputs
    )
    component = record.source_path.parent.name
    source_key = (
        f"{pipeline_id or 'unknown'}:{event.run.runId}:"
        f"{event.eventType}:{event.job.namespace}:{event.job.name}"
    )
    return (
        EvidenceItem.build(
            evidence_type=EvidenceType.LINEAGE,
            subtype=f"openlineage_{event.eventType.lower()}",
            authority=EvidenceAuthority.RUNTIME_OBSERVED,
            source_system="openlineage-spark",
            source_key=source_key,
            summary=(
                f"{event.eventType} {event.job.namespace}/{event.job.name}，"
                f"输入={len(input_ids)}，输出={len(output_ids)}"
            ),
            payload={
                "openlineage_event": event.model_dump(mode="json"),
                "source_path": str(record.source_path),
                "canonical_input_dataset_ids": input_ids,
                "canonical_output_dataset_ids": output_ids,
            },
            scope=scope_for(
                request,
                run_ids={
                    key: value
                    for key, value in {
                        "pipeline": pipeline_id or "",
                        "openlineage": event.run.runId,
                    }.items()
                    if value
                },
                dataset_ids=tuple(dict.fromkeys((*input_ids, *output_ids))),
                component_ids=(component,),
            ),
            raw_refs=(str(record.source_path),),
            observed_at=event.eventTime,
        ),
        unresolved,
    )


def _dataset_alias_map(
    artifact: PlannedLineageArtifact,
) -> dict[str, str]:
    aliases: dict[str, str] = {}
    for canonical_name, definition in artifact.datasets.items():
        for name in (
            canonical_name,
            *definition.aliases,
            definition.lake_path,
            definition.trino_name,
        ):
            aliases[_normalize_dataset_name(name)] = canonical_name
    return aliases


def _canonical_dataset(
    dataset: OpenLineageDataset,
    alias_map: dict[str, str],
    unresolved: set[str],
) -> str:
    candidates = (
        dataset.name,
        f"{dataset.namespace.rstrip('/')}/{dataset.name.lstrip('/')}",
    )
    for candidate in candidates:
        normalized = _normalize_dataset_name(candidate)
        canonical = alias_map.get(normalized)
        if canonical is not None:
            return canonical
        prefix_matches = [
            (alias, canonical_id)
            for alias, canonical_id in alias_map.items()
            if normalized.startswith(alias.rstrip("/") + "/")
        ]
        if prefix_matches:
            return max(prefix_matches, key=lambda item: len(item[0]))[1]
    unresolved.add(dataset.name)
    return f"{dataset.namespace}:{dataset.name}"


def _normalize_dataset_name(value: str) -> str:
    normalized = value.strip().rstrip("/")
    if normalized.startswith("s3://"):
        normalized = "s3a://" + normalized.removeprefix("s3://")
    return normalized


def _resolve_pipeline_id(
    request: EvidenceCollectionRequest,
    path: str,
    status_ids: tuple[str, ...],
) -> str | None:
    candidates = {
        value
        for value in (request.pipeline_run_id, _pipeline_id_from_path(path), *status_ids)
        if value
    }
    return request.pipeline_run_id or (next(iter(candidates)) if len(candidates) == 1 else None)


def _pipeline_id_from_path(path: str) -> str | None:
    for part in Path(path).parts:
        if part.startswith("pipeline_run_id="):
            return part.removeprefix("pipeline_run_id=")
    return None


def _payload_digest(payload: dict[str, object]) -> str:
    body = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(body.encode()).hexdigest()[:16]
