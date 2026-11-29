"""Gate report 与 run_manifest 的集合对齐。"""

from __future__ import annotations

from .manifest_models import GateManifestRecord
from .models import GateItemArtifact
from .provider_models import EvidenceIssue, GateEvidenceRequest, GateSourceBundle


class GateSetAligner:
    """选择 Finding，并对齐 report/manifest 的 Gate 集合。"""

    def select(
        self,
        sources: GateSourceBundle,
        request: GateEvidenceRequest,
    ) -> tuple[list[GateItemArtifact], list[EvidenceIssue]]:
        if sources.report is None:
            return [], []
        if not request.focus_finding_ids:
            return list(sources.report.gates), []
        focus = set(request.focus_finding_ids)
        selected = [item for item in sources.report.gates if item.id in focus]
        found = {item.id for item in selected}
        return selected, [
            EvidenceIssue(
                code="FOCUS_GATE_NOT_FOUND",
                message=f"focus Gate 不在 report 中：{gate_id}",
                severity="warning",
                source="gate_report",
                gate_id=gate_id,
            )
            for gate_id in sorted(focus - found)
        ]

    def index_manifest(
        self,
        rows: list[GateManifestRecord],
    ) -> tuple[dict[str, GateManifestRecord], list[EvidenceIssue]]:
        indexed: dict[str, GateManifestRecord] = {}
        issues: list[EvidenceIssue] = []
        for row in rows:
            if row.gate_id in indexed:
                issues.append(
                    EvidenceIssue(
                        code="DUPLICATE_GATE_ID",
                        message=f"manifest 中 Gate ID 重复：{row.gate_id}",
                        severity="error",
                        source="run_manifest",
                        gate_id=row.gate_id,
                    )
                )
                continue
            indexed[row.gate_id] = row
        return indexed, issues

    def reconcile(
        self,
        selected: list[GateItemArtifact],
        manifest_index: dict[str, GateManifestRecord],
        request: GateEvidenceRequest,
    ) -> list[EvidenceIssue]:
        issues: list[EvidenceIssue] = []
        selected_ids = {item.id for item in selected}
        for gate_id in sorted(selected_ids - set(manifest_index)):
            issues.append(
                EvidenceIssue(
                    code="GATE_MISSING_IN_MANIFEST",
                    message=f"report 中存在但 manifest 缺少：{gate_id}",
                    severity="warning",
                    source="run_manifest",
                    gate_id=gate_id,
                )
            )
        if not request.focus_finding_ids:
            for gate_id in sorted(set(manifest_index) - selected_ids):
                issues.append(
                    EvidenceIssue(
                        code="GATE_MISSING_IN_REPORT",
                        message=f"manifest 中存在但 report 缺少：{gate_id}",
                        severity="warning",
                        source="gate_report",
                        gate_id=gate_id,
                    )
                )
        return issues
