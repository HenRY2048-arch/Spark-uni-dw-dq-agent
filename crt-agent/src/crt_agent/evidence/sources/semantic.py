"""把 Gate 语义和指标字典接入统一证据层。"""

from __future__ import annotations

from crt_agent.providers.semantic import (
    GateSemanticCatalogReader,
    MetricDictionaryReader,
    StaticGateSemanticReader,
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


class SemanticEvidenceSource(EvidenceSource):
    """采集 Gate 规则说明和指标口径。

    本类不决定某个指标值意味着成功还是失败，只提供后续 Fact/Skill 可以引用
    的版本化解释材料。
    """

    def __init__(
        self,
        *,
        gate_semantics: StaticGateSemanticReader | None = None,
        database_gate_semantics: GateSemanticCatalogReader | None = None,
        metric_dictionary: MetricDictionaryReader | None = None,
    ) -> None:
        self._gate_semantics = gate_semantics or StaticGateSemanticReader()
        self._database_gate_semantics = database_gate_semantics
        self._metric_dictionary = metric_dictionary

    @property
    def source_name(self) -> str:
        return "semantic"

    @property
    def evidence_type(self) -> EvidenceType:
        return EvidenceType.SEMANTIC

    async def collect(self, request: EvidenceCollectionRequest) -> SourceEvidence:
        items: list[EvidenceItem] = []
        issues: list[CollectionIssue] = []

        if self._database_gate_semantics is not None:
            await self._collect_database_gate_semantics(
                request,
                self._database_gate_semantics,
                items,
                issues,
            )
        elif request.gate_semantic_directory is not None:
            try:
                specs = await self._gate_semantics.read_directory(request.gate_semantic_directory)
                for spec in specs:
                    items.append(
                        EvidenceItem.build(
                            evidence_type=self.evidence_type,
                            subtype="gate_spec",
                            authority=EvidenceAuthority.SEMANTIC_CONTRACT,
                            source_system="crt-gate-semantic",
                            source_key=f"{spec.gate_id}:{spec.version}",
                            summary=f"{spec.gate_id}@{spec.version}：{spec.meaning}",
                            payload=spec.model_dump(mode="json"),
                            scope=scope_for(
                                request,
                                run_ids={"gate": request.gate_run_id}
                                if request.gate_run_id
                                else {},
                            ),
                            raw_refs=(request.gate_semantic_directory,),
                        )
                    )
            except Exception as exc:
                issues.append(
                    collection_issue(
                        "GATE_SEMANTIC_READ_FAILED",
                        self.source_name,
                        f"Gate 语义读取失败：{exc}",
                        self.evidence_type,
                        severity=IssueSeverity.ERROR,
                    )
                )
        else:
            issues.append(
                collection_issue(
                    "GATE_SEMANTIC_NOT_CONFIGURED",
                    self.source_name,
                    "没有配置 Gate 语义目录",
                    self.evidence_type,
                )
            )

        if request.metric_dictionary_enabled:
            if self._metric_dictionary is None:
                issues.append(
                    collection_issue(
                        "METRIC_DICTIONARY_CLIENT_MISSING",
                        self.source_name,
                        "启用了指标字典，但没有配置 MetricDictionaryReader",
                        self.evidence_type,
                        severity=IssueSeverity.ERROR,
                    )
                )
            else:
                try:
                    metrics = await self._metric_dictionary.read_all()
                    for metric in metrics:
                        items.append(
                            EvidenceItem.build(
                                evidence_type=self.evidence_type,
                                subtype="metric_definition",
                                authority=EvidenceAuthority.SEMANTIC_CONTRACT,
                                source_system="semantic.metric_dict",
                                source_key=(f"{metric.metric_id}:{metric.contract_version}"),
                                summary=(f"{metric.metric_id} {metric.name}：{metric.definition}"),
                                payload=metric.model_dump(mode="json"),
                                scope=scope_for(request),
                                raw_refs=(
                                    f"delta_lake.semantic.metric_dict?metric_id={metric.metric_id}",
                                ),
                                contract_hash=metric.contract_version,
                            )
                        )
                except Exception as exc:
                    issues.append(
                        collection_issue(
                            "METRIC_DICTIONARY_READ_FAILED",
                            self.source_name,
                            f"指标字典读取失败：{exc}",
                            self.evidence_type,
                            severity=IssueSeverity.ERROR,
                        )
                    )

        if not items and not any(issue.severity == IssueSeverity.ERROR for issue in issues):
            issues.append(
                collection_issue(
                    "SEMANTIC_EVIDENCE_EMPTY",
                    self.source_name,
                    "没有采集到 Gate 语义或指标定义",
                    self.evidence_type,
                    severity=IssueSeverity.ERROR,
                )
            )

        return SourceEvidence(
            source_name=self.source_name,
            evidence_type=self.evidence_type,
            items=tuple(items),
            issues=tuple(issues),
        )

    async def _collect_database_gate_semantics(
        self,
        request: EvidenceCollectionRequest,
        reader: GateSemanticCatalogReader,
        items: list[EvidenceItem],
        issues: list[CollectionIssue],
    ) -> None:
        try:
            specs = await reader.read_all()
            if not specs:
                issues.append(
                    collection_issue(
                        "GATE_SEMANTIC_DATABASE_EMPTY",
                        self.source_name,
                        "Gate 语义数据库没有 active 实例",
                        self.evidence_type,
                        severity=IssueSeverity.ERROR,
                    )
                )
                return
            for spec in specs:
                items.append(
                    EvidenceItem.build(
                        evidence_type=self.evidence_type,
                        subtype="gate_semantic_instance",
                        authority=EvidenceAuthority.SEMANTIC_CONTRACT,
                        source_system="crt-gate-semantic",
                        source_key=(
                            f"{spec.gate_id}:{spec.gate_version}:"
                            f"{spec.semantic_type_id}:{spec.semantic_type_version}"
                        ),
                        summary=f"{spec.gate_id}@{spec.gate_version}：{spec.meaning}",
                        payload=spec.model_dump(mode="json"),
                        scope=scope_for(
                            request,
                            run_ids={"gate": request.gate_run_id} if request.gate_run_id else {},
                        ),
                        raw_refs=("postgresql://crt_agent/semantic_type_version",),
                    )
                )
        except Exception as exc:
            issues.append(
                collection_issue(
                    "GATE_SEMANTIC_DATABASE_READ_FAILED",
                    self.source_name,
                    f"Gate 语义数据库读取失败：{exc}",
                    self.evidence_type,
                    severity=IssueSeverity.ERROR,
                )
            )
