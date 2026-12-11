"""Gate evidence source backed by external normalized Gate artifacts."""

from __future__ import annotations

from crt_agent.evidence.models import (
    CollectionIssue,
    EvidenceAuthority,
    EvidenceCollectionRequest,
    EvidenceItem,
    EvidenceType,
    IssueSeverity,
)
from crt_agent.evidence.source import EvidenceSource, SourceEvidence
from crt_agent.evidence.sources.common import scope_for
from crt_agent.providers.gate.models import GateReportArtifact

from ..artifacts import ArtifactReader
from ..compiler import CompiledProfile


class ProfileGateEvidenceSource(EvidenceSource):
    """Normalize one external Gate run into CRT Gate EvidenceItems."""

    def __init__(
        self,
        compiled: CompiledProfile,
        *,
        artifact_reader: ArtifactReader,
    ) -> None:
        self._compiled = compiled
        self._reader = artifact_reader

    @property
    def source_name(self) -> str:
        return "gate"

    @property
    def evidence_type(self) -> EvidenceType:
        return EvidenceType.GATE

    async def collect(self, request: EvidenceCollectionRequest) -> SourceEvidence:
        if request.gate_run_id is None or request.target_dt is None:
            return SourceEvidence(
                source_name=self.source_name,
                evidence_type=self.evidence_type,
                skipped_reason="缺少 gate_run_id 或 target_dt",
            )

        location = self._compiled.loaded.gate_artifact_path(request.gate_run_id)
        raw = await self._reader.read_text(location)
        report = GateReportArtifact.model_validate_json(raw)
        issues: list[CollectionIssue] = []
        if report.run_id != request.gate_run_id:
            issues.append(
                CollectionIssue(
                    code="GATE_RUN_ID_MISMATCH",
                    message=(
                        f"Adapter artifact run_id={report.run_id!r}, "
                        f"requested={request.gate_run_id!r}"
                    ),
                    severity=IssueSeverity.ERROR,
                    source=self.source_name,
                    evidence_type=self.evidence_type,
                )
            )

        findings: list[EvidenceItem] = []
        gate_mapping = {gate.gate_id: gate for gate in self._compiled.semantic_catalog.gates}
        for gate in report.gates:
            semantic = gate_mapping.get(gate.id)
            if semantic is None:
                issues.append(
                    CollectionIssue(
                        code="EXTERNAL_GATE_SEMANTIC_MISSING",
                        message=f"Gate {gate.id} has no adapter semantic definition",
                        severity=IssueSeverity.ERROR,
                        source=self.source_name,
                        evidence_type=self.evidence_type,
                        item_id=gate.id,
                    )
                )
                dataset_ids: tuple[str, ...] = ()
                primary = None
                affected: list[str] = []
            else:
                primary = semantic.primary_dataset_id
                affected = list(semantic.affected_dataset_ids)
                dataset_ids = tuple(dict.fromkeys((primary, *affected)))

            findings.append(
                EvidenceItem.build(
                    evidence_type=EvidenceType.GATE,
                    subtype="finding",
                    authority=EvidenceAuthority.GATE_AUTHORITATIVE,
                    source_system=f"adapter:{self._compiled.loaded.profile.profile_id}",
                    source_key=f"{request.gate_run_id}:{gate.id}:{report.contract_hash}",
                    summary=(
                        f"{gate.id} status={gate.status}, action={gate.action}, {gate.detail}"
                    ),
                    payload={
                        "gate_id": gate.id,
                        "gate_class": gate.gate_class,
                        "level": gate.level,
                        "status": gate.status,
                        "action": gate.action,
                        "metric_value": gate.metric_value,
                        "threshold": gate.threshold,
                        "detail": gate.detail,
                        "table": gate.table,
                        "primary_dataset_id": primary,
                        "affected_dataset_ids": affected,
                        "run_id": report.run_id,
                        "dt": request.target_dt,
                        "policy_version": report.policy_version,
                        "contract_hash": report.contract_hash,
                        "input_fingerprint": report.input_fingerprint,
                    },
                    scope=scope_for(
                        request,
                        run_ids={"gate": request.gate_run_id},
                        dataset_ids=dataset_ids,
                    ),
                    raw_refs=(location,),
                    contract_hash=report.contract_hash,
                )
            )

        run_item = EvidenceItem.build(
            evidence_type=EvidenceType.GATE,
            subtype="run",
            authority=EvidenceAuthority.GATE_AUTHORITATIVE,
            source_system=f"adapter:{self._compiled.loaded.profile.profile_id}",
            source_key=f"{request.gate_run_id}:external",
            summary=(
                f"External Gate run {request.gate_run_id} "
                f"overall={report.overall}, gates={len(report.gates)}"
            ),
            payload={
                "integrity": {
                    "status": "invalid" if issues else "complete",
                    "reasons": [issue.message for issue in issues],
                },
                "limitations": list(report.limitations),
                "source_refs": {"gate_report": location},
            },
            scope=scope_for(request, run_ids={"gate": request.gate_run_id}),
            raw_refs=(location,),
            contract_hash=report.contract_hash,
            issues=tuple(issues),
        )
        return SourceEvidence(
            source_name=self.source_name,
            evidence_type=self.evidence_type,
            items=(run_item, *findings),
            issues=tuple(issues),
        )
