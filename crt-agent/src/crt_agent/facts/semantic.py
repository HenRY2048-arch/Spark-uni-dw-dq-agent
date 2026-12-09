"""Build SemanticContext from Gate findings and versioned Gate semantics."""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from pydantic import BaseModel, ConfigDict

from crt_agent.catalog.semantic_repository import GateSemanticReader, ResolvedGateSemantic
from crt_agent.contracts.models import SemanticContext
from crt_agent.evidence.models import EvidenceBundle, EvidenceItem, EvidenceType


class MissingGateSemantic(BaseModel):
    """One selected Gate whose exact semantic instance could not be resolved."""

    model_config = ConfigDict(frozen=True)

    gate_id: str
    gate_version: str
    reason: str


class SemanticContextBuildResult(BaseModel):
    """Context plus all semantic gaps that the sufficiency layer must consider."""

    model_config = ConfigDict(frozen=True)

    context: SemanticContext
    missing_gate_semantics: tuple[MissingGateSemantic, ...] = ()
    issues: tuple[str, ...] = ()

    @property
    def complete(self) -> bool:
        return not self.missing_gate_semantics and not self.issues


def build_semantic_context(
    bundle: EvidenceBundle,
    reader: GateSemanticReader,
) -> SemanticContextBuildResult:
    """Compose Gate specs and metric definitions without calling an LLM.

    Gate semantics are resolved by exact Gate ID and Gate version. Missing or
    conflicting semantics remain explicit and are never replaced by a latest
    version fallback.
    """

    requested, missing, issues = _gate_versions(bundle)
    resolved = reader.get_gate_semantics(requested)

    gate_specs: dict[str, dict[str, Any]] = {}
    for (gate_id, gate_version), gate_semantic in sorted(resolved.items()):
        gate_specs[gate_id] = _gate_spec(gate_semantic)

    for gate_id, gate_version in sorted(requested.items()):
        if (gate_id, gate_version) not in resolved:
            missing.append(
                MissingGateSemantic(
                    gate_id=gate_id,
                    gate_version=gate_version,
                    reason="没有匹配到 active Gate 语义实例和语义类型版本",
                )
            )

    metrics, metric_issues, metric_evidence_ids = _metrics(bundle)
    issues.extend(metric_issues)
    return SemanticContextBuildResult(
        context=SemanticContext(
            gate_specs=gate_specs,
            metrics=metrics,
            source_evidence_ids=metric_evidence_ids,
        ),
        missing_gate_semantics=tuple(missing),
        issues=tuple(dict.fromkeys(issues)),
    )


def _gate_versions(
    bundle: EvidenceBundle,
) -> tuple[dict[str, str], list[MissingGateSemantic], list[str]]:
    requested: dict[str, str] = {}
    missing: list[MissingGateSemantic] = []
    issues: list[str] = []
    for item in bundle.items_of_type(EvidenceType.GATE):
        if item.subtype != "finding":
            continue
        gate_id = _text(item.payload.get("gate_id"))
        gate_version = _text(item.payload.get("policy_version"))
        if gate_id is None or gate_version is None:
            issues.append(f"Gate evidence {item.evidence_id} 缺少 gate_id 或 policy_version")
            continue
        previous = requested.get(gate_id)
        if previous is not None and previous != gate_version:
            issues.append(
                f"Gate {gate_id} 在一次 Bundle 中出现多个版本：{previous}, {gate_version}"
            )
            continue
        requested[gate_id] = gate_version
    return requested, missing, issues


def _metrics(
    bundle: EvidenceBundle,
) -> tuple[dict[str, dict[str, Any]], list[str], tuple[str, ...]]:
    by_metric: dict[str, list[EvidenceItem]] = defaultdict(list)
    for item in bundle.items_of_type(EvidenceType.SEMANTIC):
        if item.subtype != "metric_definition":
            continue
        metric_id = _text(item.payload.get("metric_id"))
        if metric_id is None:
            continue
        by_metric[metric_id].append(item)

    metrics: dict[str, dict[str, Any]] = {}
    issues: list[str] = []
    evidence_ids: list[str] = []
    for metric_id, items in sorted(by_metric.items()):
        source_keys = {item.source_key for item in items}
        if len(source_keys) > 1:
            issues.append(
                f"Metric {metric_id} 在一次 Bundle 中出现多个版本："
                + ", ".join(sorted(source_keys))
            )
            continue
        metrics[metric_id] = dict(items[0].payload)
        evidence_ids.extend(item.evidence_id for item in items)
    return metrics, issues, tuple(dict.fromkeys(evidence_ids))


def _gate_spec(gate: ResolvedGateSemantic) -> dict[str, Any]:
    return {
        "gate_id": gate.gate_id,
        "version": gate.gate_version,
        "gate_version": gate.gate_version,
        "semantic_type_id": gate.semantic_type_id,
        "semantic_type_version": gate.semantic_type_version,
        "meaning": gate.meaning,
        "algorithm_ref": gate.algorithm_ref,
        "slots_schema": gate.slots_schema,
        "slots": gate.slots,
        "status_semantics": gate.status_semantics,
        "known_limitations": list(gate.known_limitations),
        "required_evidence": list(gate.required_evidence),
        "allowed_probe_ids": list(gate.allowed_probe_ids),
        "forbidden_inferences": list(gate.forbidden_inferences),
    }


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None
