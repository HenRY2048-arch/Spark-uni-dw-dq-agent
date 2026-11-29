"""把 Gate 原始记录转换为 GateFindingEvidence。"""

from __future__ import annotations

from .artifact_reader import GateArtifactReader
from .dataset_resolver import EmptyGateDatasetResolver, GateDatasetResolver
from .manifest_models import GateManifestRecord
from .models import GateItemArtifact
from .provider_models import (
    EvidenceIssue,
    GateEvidenceRequest,
    GateFindingEvidence,
)


class GateFindingMapper:
    """组装 GateFindingEvidence，并检查 report/manifest 字段差异。"""

    def __init__(
        self,
        artifact_reader: GateArtifactReader,
        dataset_resolver: GateDatasetResolver | None = None,
    ) -> None:
        self._artifact_reader = artifact_reader
        self._dataset_resolver = dataset_resolver or EmptyGateDatasetResolver()

    def map_findings(
        self,
        selected: list[GateItemArtifact],
        manifest_index: dict[str, GateManifestRecord],
        request: GateEvidenceRequest,
    ) -> tuple[list[GateFindingEvidence], list[EvidenceIssue]]:
        issues: list[EvidenceIssue] = []
        findings = [
            self._map_one(item, manifest_index.get(item.id), request, issues) for item in selected
        ]
        return findings, issues

    def _map_one(
        self,
        item: GateItemArtifact,
        manifest_row: GateManifestRecord | None,
        request: GateEvidenceRequest,
        issues: list[EvidenceIssue],
    ) -> GateFindingEvidence:
        finding_issues: list[EvidenceIssue] = []
        if manifest_row is None:
            finding_issues.append(
                _warning(
                    "MANIFEST_ROW_MISSING",
                    "run_manifest",
                    "无法从 manifest 校验这条 Finding",
                    item.id,
                )
            )
        else:
            if item.status != manifest_row.status:
                finding_issues.append(
                    _error(
                        "GATE_STATUS_MISMATCH",
                        "gate_report",
                        f"report={item.status}，manifest={manifest_row.status}",
                        item.id,
                    )
                )
            if item.action != manifest_row.action_taken:
                finding_issues.append(
                    _error(
                        "GATE_ACTION_MISMATCH",
                        "gate_report",
                        f"report={item.action}，manifest={manifest_row.action_taken}",
                        item.id,
                    )
                )
        dataset = self._dataset_resolver.resolve(item.id, item.table)
        if dataset.unresolved_aliases:
            finding_issues.append(
                _warning(
                    "DATASET_UNRESOLVED",
                    "dataset_catalog",
                    f"无法解析 Dataset alias：{', '.join(dataset.unresolved_aliases)}",
                    item.id,
                )
            )
        issues.extend(finding_issues)
        return GateFindingEvidence(
            gate_id=item.id,
            gate_class=item.gate_class,
            level=item.level,
            status=item.status,
            action=item.action,
            metric_value=item.metric_value,
            threshold=item.threshold,
            detail=item.detail,
            table=item.table,
            primary_dataset_id=dataset.primary_dataset_id,
            affected_dataset_ids=dataset.affected_dataset_ids,
            run_id=request.gate_run_id,
            dt=manifest_row.dt if manifest_row is not None else request.target_dt,
            contract_hash=manifest_row.contract_hash if manifest_row is not None else "",
            input_fingerprint=(manifest_row.input_fingerprint if manifest_row is not None else ""),
            raw_refs=[self._artifact_reader.object_key(request.gate_run_id)],
            issues=finding_issues,
        )


def _error(
    code: str,
    source: str,
    message: str,
    gate_id: str,
) -> EvidenceIssue:
    return EvidenceIssue(
        code=code,
        message=message,
        severity="error",
        source=source,
        gate_id=gate_id,
    )


def _warning(
    code: str,
    source: str,
    message: str,
    gate_id: str,
) -> EvidenceIssue:
    return EvidenceIssue(
        code=code,
        message=message,
        severity="warning",
        source=source,
        gate_id=gate_id,
    )
