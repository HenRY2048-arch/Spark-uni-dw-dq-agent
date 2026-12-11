"""Semantic evidence assembled from an external profile pack."""

from __future__ import annotations

from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceCollectionRequest,
    EvidenceItem,
    EvidenceType,
)
from crt_agent.evidence.source import EvidenceSource, SourceEvidence
from crt_agent.evidence.sources.common import scope_for

from ..compiler import CompiledProfile


class ProfileSemanticEvidenceSource(EvidenceSource):
    """Expose Profile Gate semantics and metric definitions as SEMANTIC evidence."""

    def __init__(self, compiled: CompiledProfile) -> None:
        self._compiled = compiled

    @property
    def source_name(self) -> str:
        return "semantic"

    @property
    def evidence_type(self) -> EvidenceType:
        return EvidenceType.SEMANTIC

    async def collect(self, request: EvidenceCollectionRequest) -> SourceEvidence:
        items: list[EvidenceItem] = []
        scope = scope_for(
            request,
            run_ids={"gate": request.gate_run_id} if request.gate_run_id else {},
        )
        type_versions = {
            (item.semantic_type_id, item.version): item
            for item in self._compiled.semantic_catalog.semantic_type_versions
        }
        for gate in self._compiled.semantic_catalog.gates:
            type_version = type_versions[(gate.semantic_type_id, gate.semantic_type_version)]
            spec = {
                "gate_id": gate.gate_id,
                "version": gate.gate_version,
                "gate_version": gate.gate_version,
                "semantic_type_id": gate.semantic_type_id,
                "semantic_type_version": gate.semantic_type_version,
                "meaning": gate.meaning,
                "algorithm_ref": gate.algorithm_ref,
                "slots_schema": {
                    name: definition.model_dump(mode="json")
                    for name, definition in type_version.slot_schema.items()
                },
                "slots": gate.slots,
                "status_semantics": type_version.status_semantics,
                "known_limitations": list(
                    dict.fromkeys((*type_version.known_limitations, *gate.specific_limitations))
                ),
                "required_evidence": list(type_version.required_evidence),
                "allowed_probe_ids": list(type_version.allowed_probe_ids),
                "forbidden_inferences": list(type_version.forbidden_inferences),
            }
            items.append(
                EvidenceItem.build(
                    evidence_type=EvidenceType.SEMANTIC,
                    subtype="gate_semantic_instance",
                    authority=EvidenceAuthority.SEMANTIC_CONTRACT,
                    source_system=f"adapter:{self._compiled.loaded.profile.profile_id}",
                    source_key=(
                        f"{gate.gate_id}:{gate.gate_version}:"
                        f"{gate.semantic_type_id}:{gate.semantic_type_version}"
                    ),
                    summary=f"{gate.gate_id}@{gate.gate_version}: {gate.meaning}",
                    payload=spec,
                    scope=scope,
                    raw_refs=(str(self._compiled.loaded.semantic_catalog_path),),
                )
            )

        for metric in self._compiled.loaded.metric_specs():
            items.append(
                EvidenceItem.build(
                    evidence_type=EvidenceType.SEMANTIC,
                    subtype="metric_definition",
                    authority=EvidenceAuthority.SEMANTIC_CONTRACT,
                    source_system=f"adapter:{self._compiled.loaded.profile.profile_id}",
                    source_key=f"{metric.metric_id}:{metric.version}",
                    summary=f"{metric.metric_id} {metric.name}: {metric.definition}",
                    payload=metric.payload(),
                    scope=scope,
                    raw_refs=(str(self._compiled.loaded.metrics_path),),
                    contract_hash=metric.version,
                )
            )

        return SourceEvidence(
            source_name=self.source_name,
            evidence_type=self.evidence_type,
            items=tuple(items),
        )
