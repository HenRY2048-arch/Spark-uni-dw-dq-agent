"""把受控 Probe 的原始结果接入统一证据层。"""

from __future__ import annotations

from crt_agent.providers.probe import (
    ProbeProvider,
    ProbeRequest,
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
from .common import scope_for


class ProbeEvidenceSource(EvidenceSource):
    """执行请求中已经授权的预注册 Probe。

    Probe 通常不参与首次采集，而是在证据充分性判断后按需追加。每次执行都会
    生成独立 execution_id，因此不会覆盖历史观察。
    """

    def __init__(self, provider: ProbeProvider) -> None:
        self._provider = provider

    @property
    def source_name(self) -> str:
        return "probe"

    @property
    def evidence_type(self) -> EvidenceType:
        return EvidenceType.PROBE

    async def collect(self, request: EvidenceCollectionRequest) -> SourceEvidence:
        if not request.probe_requests:
            return SourceEvidence(
                source_name=self.source_name,
                evidence_type=self.evidence_type,
                skipped_reason="本次没有请求 Probe",
            )

        items: list[EvidenceItem] = []
        issues: list[CollectionIssue] = []
        for probe in request.probe_requests:
            try:
                result = await self._provider.execute(
                    ProbeRequest(
                        case_id=request.case_id,
                        probe_id=probe.probe_id,
                        gate_id=probe.gate_id,
                        max_rows=probe.max_rows,
                    )
                )
            except Exception as exc:
                issues.append(
                    CollectionIssue(
                        code="PROBE_EXECUTION_FAILED",
                        message=f"Probe {probe.probe_id} 执行失败：{exc}",
                        severity=IssueSeverity.ERROR,
                        source=self.source_name,
                        evidence_type=self.evidence_type,
                    )
                )
                continue

            initial_issues: tuple[CollectionIssue, ...] = ()
            items.append(
                EvidenceItem.build(
                    evidence_type=self.evidence_type,
                    subtype="query_result",
                    authority=EvidenceAuthority.PROBE_RAW,
                    source_system="trino-probe",
                    source_key=(f"{result.case_id}:{result.probe_id}:{result.execution_id}"),
                    summary=(f"Probe {result.probe_id} 返回 {len(result.rows)} 行"),
                    payload=result.model_dump(mode="json"),
                    scope=scope_for(
                        request,
                        run_ids={"gate": result.gate_id} if result.gate_id else {},
                    ),
                    raw_refs=(result.raw_ref,) if result.raw_ref else (),
                    observed_at=result.completed_at,
                    issues=initial_issues,
                )
            )

        return SourceEvidence(
            source_name=self.source_name,
            evidence_type=self.evidence_type,
            items=tuple(items),
            issues=tuple(issues),
        )
