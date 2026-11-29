"""Gate 证据读取、对齐与输出的统一入口。"""

from __future__ import annotations

from .artifact_reader import GateArtifactReader
from .dataset_resolver import GateDatasetResolver
from .finding_mapper import GateFindingMapper
from .identity_validator import GateIdentityValidator
from .integrity_policy import GateIntegrityPolicy
from .ops_reader import GateOpsReader
from .provider_models import GateEvidenceRequest, GateEvidenceResult
from .set_aligner import GateSetAligner
from .source_loader import GateSourceLoader


class GateProvider:
    """Gate 证据构建的唯一领域 Provider。"""

    def __init__(
        self,
        artifact_reader: GateArtifactReader,
        ops_reader: GateOpsReader,
        dataset_resolver: GateDatasetResolver | None = None,
    ) -> None:
        self._artifact_reader = artifact_reader
        self._source_loader = GateSourceLoader(artifact_reader, ops_reader)
        self._identity_validator = GateIdentityValidator()
        self._set_aligner = GateSetAligner()
        self._finding_mapper = GateFindingMapper(artifact_reader, dataset_resolver)
        self._integrity_policy = GateIntegrityPolicy()

    async def build_evidence(self, request: GateEvidenceRequest) -> GateEvidenceResult:
        """构建本次 Gate 证据的唯一公开入口。"""
        sources = await self._source_loader.load(request)
        issues = list(sources.issues)
        issues.extend(self._identity_validator.validate(request, sources))

        selected, selection_issues = self._set_aligner.select(sources, request)
        issues.extend(selection_issues)
        manifest_index, index_issues = self._set_aligner.index_manifest(sources.manifest)
        issues.extend(index_issues)
        issues.extend(self._set_aligner.reconcile(selected, manifest_index, request))

        findings, finding_issues = self._finding_mapper.map_findings(
            selected,
            manifest_index,
            request,
        )
        issues.extend(finding_issues)

        integrity = self._integrity_policy.assess(sources, issues)
        return GateEvidenceResult(
            request=request,
            integrity=integrity,
            findings=findings,
            issues=issues,
            source_refs=self._source_refs(request),
            limitations=(sources.report.limitations if sources.report is not None else [])
            + [issue.message for issue in issues if issue.severity == "warning"],
        )

    def _source_refs(self, request: GateEvidenceRequest) -> dict[str, str]:
        refs = {
            "gate_report": self._artifact_reader.object_key(request.gate_run_id),
            "run_manifest": (f"delta_lake.ops.run_manifest?run_id={request.gate_run_id}"),
        }
        if request.include_partition_status:
            refs["partition_status"] = f"delta_lake.ops.partition_status?dt={request.target_dt}"
        return refs
