from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Literal, TypeVar

from pydantic import BaseModel, ConfigDict, Field

from crt_agent.contracts.models import FactSheet, SkillSelection, SufficiencyResult
from crt_agent.evidence.models import EvidenceBundle, EvidenceType
from crt_agent.facts.semantic import SemanticContextBuildResult

if TYPE_CHECKING:
    from .skill_registry import SkillInfo

_T = TypeVar("_T")


class SkillMetadata(BaseModel):
    """Skill 的元数据。"""

    model_config = ConfigDict(extra="forbid")

    name: str
    version: str = "1"
    status: Literal["placeholder", "draft", "active", "deprecated"]
    description: str
    triggers: dict[str, list[str]] = Field(default_factory=dict)
    required_evidence: list[EvidenceType] = Field(default_factory=list)
    optional_evidence: list[EvidenceType] = Field(default_factory=list)
    forbidden_evidence: list[EvidenceType] = Field(default_factory=list)
    allowed_probe_ids: list[str] = Field(default_factory=list)


class SkillRouter:
    """根据 FactSheet 和证据信号选择 active Skill。"""

    def __init__(self, skills: Iterable[SkillInfo]) -> None:
        self._skills = tuple(sorted(skills, key=lambda skill: skill.name))

    def select(
        self,
        *,
        fact_sheet: FactSheet,
        bundle: EvidenceBundle,
    ) -> SkillSelection:
        """确定匹配的 Skill，不调用 LLM，也不执行 Skill 或 Probe。"""

        signals = _current_signals(fact_sheet, bundle)
        selected = [
            skill
            for skill in self._skills
            if skill.status == "active" and _triggers_match(skill.metadata.triggers, signals)
        ]
        if not selected:
            return SkillSelection(reason="没有匹配的 active Skill")

        required = _ordered_union(
            evidence for skill in selected for evidence in skill.metadata.required_evidence
        )
        optional = _ordered_union(
            evidence for skill in selected for evidence in skill.metadata.optional_evidence
        )
        forbidden = _ordered_union(
            evidence for skill in selected for evidence in skill.metadata.forbidden_evidence
        )
        allowed_probe_ids = _ordered_nonempty_intersection(
            skill.metadata.allowed_probe_ids for skill in selected
        )
        return SkillSelection(
            selected_skill_ids=tuple(skill.name for skill in selected),
            required_evidence_types=required,
            optional_evidence_types=optional,
            forbidden_evidence_types=forbidden,
            allowed_probe_ids=allowed_probe_ids,
            reason="匹配 Skill：" + ", ".join(skill.name for skill in selected),
        )


def _current_signals(
    fact_sheet: FactSheet,
    bundle: EvidenceBundle,
) -> dict[str, set[str]]:
    signals: dict[str, set[str]] = {
        "gate_ids": set(),
        "gate_statuses": set(),
        "fact_types": set(),
        "component_subtypes": set(),
        "window_names": set(),
    }
    facts = (*fact_sheet.confirmed_facts, *fact_sheet.conflicts)
    for fact in facts:
        signals["fact_types"].add(fact.fact_type)
        signals["gate_ids"].update(fact.gate_ids)
        signals["window_names"].update(fact.window_names)
        status = fact.payload.get("status")
        if isinstance(status, str) and status:
            signals["gate_statuses"].add(status)

    for item in bundle.items:
        signals["window_names"].update(window.name for window in item.scope.windows)
        if item.evidence_type == EvidenceType.RUNTIME:
            signals["component_subtypes"].add(item.subtype)
        if item.evidence_type == EvidenceType.GATE and item.subtype == "finding":
            gate_id = item.payload.get("gate_id")
            status = item.payload.get("status")
            if isinstance(gate_id, str) and gate_id:
                signals["gate_ids"].add(gate_id)
            if isinstance(status, str) and status:
                signals["gate_statuses"].add(status)
    return signals


def _triggers_match(
    triggers: dict[str, list[str]],
    signals: dict[str, set[str]],
) -> bool:
    if not triggers:
        return False
    return all(signals.get(key, set()) & set(values) for key, values in triggers.items())


def _ordered_union(values: Iterable[_T]) -> tuple[_T, ...]:
    return tuple(dict.fromkeys(values))


def _ordered_nonempty_intersection(groups: Iterable[Iterable[_T]]) -> tuple[_T, ...]:
    """Intersect Probe permissions without letting empty metadata veto a Probe.

    An empty ``allowed_probe_ids`` means the Skill does not contribute Probe
    permissions. It is not an explicit prohibition; Skills that need to forbid
    Probe evidence declare it in ``forbidden_evidence`` instead.
    """

    materialized: list[tuple[_T, ...]] = []
    for group in groups:
        values = tuple(dict.fromkeys(group))
        if values:
            materialized.append(values)
    if not materialized:
        return ()
    common = set(materialized[0])
    for group in materialized[1:]:
        common &= set(group)
    return tuple(value for value in materialized[0] if value in common)


def assess_sufficiency(
    *,
    fact_sheet: FactSheet,
    bundle: EvidenceBundle,
    semantic: SemanticContextBuildResult,
    skill_selection: SkillSelection,
    registered_probe_ids: Iterable[str] = (),
    probe_attempted: bool = False,
    probe_completed: bool = False,
) -> SufficiencyResult:
    """判断当前证据应进入事实报告、Probe 还是原因分析。"""

    if not semantic.complete:
        return SufficiencyResult(
            route="stop",
            missing_evidence=tuple(semantic.issues)
            + tuple(
                f"Gate {item.gate_id}@{item.gate_version} 缺少语义：{item.reason}"
                for item in semantic.missing_gate_semantics
            ),
            evidence_refs=fact_sheet.evidence_refs,
            reason="Gate 语义不完整，不能进行业务解释",
        )

    if bundle.status.value in {"invalid", "empty"}:
        return SufficiencyResult(
            route="stop",
            missing_evidence=tuple(issue.message for issue in bundle.issues),
            evidence_refs=fact_sheet.evidence_refs,
            reason=f"EvidenceBundle 状态为 {bundle.status.value}",
        )

    if not skill_selection.selected_skill_ids or not fact_sheet.confirmed_facts:
        return SufficiencyResult(
            route="facts_only",
            missing_evidence=fact_sheet.missing_evidence,
            evidence_refs=fact_sheet.evidence_refs,
            reason="没有匹配 Skill 或没有可分析事实",
        )

    present_types = {item.evidence_type for item in bundle.items}
    if not probe_completed:
        present_types.discard(EvidenceType.PROBE)
    forbidden = sorted(
        present_types & set(skill_selection.forbidden_evidence_types),
        key=lambda item: item.value,
    )
    if forbidden:
        return SufficiencyResult(
            route="facts_only",
            missing_evidence=fact_sheet.missing_evidence,
            evidence_refs=fact_sheet.evidence_refs,
            reason="证据包包含 Skill 禁止使用的证据类型："
            + ", ".join(item.value for item in forbidden),
        )

    missing_types = tuple(
        evidence_type
        for evidence_type in skill_selection.required_evidence_types
        if evidence_type not in present_types
    )
    missing_messages = (
        tuple(f"缺少必需证据类型：{evidence_type.value}" for evidence_type in missing_types)
        + fact_sheet.missing_evidence
    )
    if not missing_types:
        return SufficiencyResult(
            route="analysis_ready",
            missing_evidence=fact_sheet.missing_evidence,
            evidence_refs=fact_sheet.evidence_refs,
            reason="Skill 触发命中且必需证据齐全",
        )

    registered = set(registered_probe_ids)
    candidate_probes = tuple(
        probe_id for probe_id in skill_selection.allowed_probe_ids if probe_id in registered
    )
    if candidate_probes and not probe_attempted:
        return SufficiencyResult(
            route="needs_probe",
            missing_evidence=missing_messages,
            candidate_probe_ids=candidate_probes,
            evidence_refs=fact_sheet.evidence_refs,
            reason="缺少必需证据，存在已授权的只读 Probe",
        )

    return SufficiencyResult(
        route="facts_only",
        missing_evidence=missing_messages,
        candidate_probe_ids=candidate_probes,
        evidence_refs=fact_sheet.evidence_refs,
        reason="缺少必需证据，且没有可再次执行的 Probe",
    )
