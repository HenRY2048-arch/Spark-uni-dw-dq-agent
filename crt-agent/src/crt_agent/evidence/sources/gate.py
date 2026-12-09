"""把现有 GateProvider 接入统一证据采集层。"""

from __future__ import annotations

from crt_agent.providers.gate import (
    GateEvidenceRequest,
    GateProvider,
)

from ..models import (
    EvidenceAuthority,
    EvidenceCollectionRequest,
    EvidenceItem,
    EvidenceType,
    IssueSeverity,
)
from ..source import EvidenceSource, SourceEvidence
from .common import collection_issue, from_provider_issue, scope_for


class GateEvidenceSource(EvidenceSource):
    """采集一次 Gate run 的完整规则结果。

    GateProvider 已经负责 Gate report、run_manifest 和 partition_status 的交叉
    校验。本类只把校验后的 Finding 转成统一 EvidenceItem。
    """

    def __init__(self, provider: GateProvider) -> None:
        self._provider = provider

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

        result = await self._provider.build_evidence(
            GateEvidenceRequest(
                case_id=request.case_id,
                target_dt=request.target_dt,
                gate_run_id=request.gate_run_id,
                focus_finding_ids=list(request.focus_finding_ids),
                include_partition_status=request.include_partition_status,
            )
        )

        issues = tuple(from_provider_issue(issue, self.evidence_type) for issue in result.issues)
        if not result.findings:
            issues += (
                collection_issue(
                    "GATE_FINDINGS_EMPTY",
                    self.source_name,
                    "Gate 结果中没有可分析 Finding",
                    self.evidence_type,
                    severity=IssueSeverity.ERROR,
                ),
            )

        run_scope = scope_for(
            request,
            run_ids={"gate": request.gate_run_id},
        )
        source_refs = tuple(dict.fromkeys(result.source_refs.values()))
        items: list[EvidenceItem] = [
            EvidenceItem.build(
                evidence_type=self.evidence_type,
                subtype="run",
                authority=EvidenceAuthority.GATE_AUTHORITATIVE,
                source_system="crt-gate",
                source_key=f"{request.gate_run_id}:{result.integrity.status}",
                summary=(
                    f"Gate run {request.gate_run_id} 完整性为 "
                    f"{result.integrity.status}，共 {len(result.findings)} 条 Finding"
                ),
                payload={
                    "integrity": result.integrity.model_dump(mode="json"),
                    "limitations": result.limitations,
                    "source_refs": result.source_refs,
                },
                scope=run_scope,
                raw_refs=source_refs,
                issues=issues,
            )
        ]

        for finding in result.findings:
            finding_issues = tuple(
                from_provider_issue(issue, self.evidence_type) for issue in finding.issues
            )
            items.append(
                EvidenceItem.build(
                    evidence_type=self.evidence_type,
                    subtype="finding",
                    authority=EvidenceAuthority.GATE_AUTHORITATIVE,
                    source_system="crt-gate",
                    source_key=(f"{finding.run_id}:{finding.gate_id}:{finding.contract_hash}"),
                    summary=(
                        f"{finding.gate_id} 状态={finding.status}，"
                        f"动作={finding.action}，{finding.detail}"
                    ),
                    payload=finding.model_dump(mode="json"),
                    scope=scope_for(
                        request,
                        run_ids={"gate": finding.run_id},
                        dataset_ids=tuple(
                            dict.fromkeys(
                                (
                                    *(
                                        (finding.primary_dataset_id,)
                                        if finding.primary_dataset_id
                                        else ()
                                    ),
                                    *finding.affected_dataset_ids,
                                )
                            )
                        ),
                    ),
                    raw_refs=tuple(dict.fromkeys((*finding.raw_refs, *source_refs))),
                    contract_hash=finding.contract_hash or None,
                    issues=finding_issues,
                )
            )

        return SourceEvidence(
            source_name=self.source_name,
            evidence_type=self.evidence_type,
            items=tuple(items),
            issues=issues,
        )
