from __future__ import annotations

from pathlib import Path

from crt_agent.analysis import SkillRegistry, SkillRouter
from crt_agent.contracts.models import Fact, FactSheet
from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
)


def test_skill_router_selects_generic_and_specific_gate_skills() -> None:
    router = _router()
    finding = _gate_finding("IV-1-03", "blocked")
    sheet = FactSheet(confirmed_facts=(_gate_status_fact(finding, status="blocked"),))

    selection = router.select(fact_sheet=sheet, bundle=_bundle(finding))

    assert selection.selected_skill_ids == (
        "diagnose-consume-pairing",
        "diagnose-gate-finding",
    )
    assert selection.allowed_probe_ids == ("cube.consume_pairing_orphans",)
    assert "diagnose-heat-reconciliation" not in selection.selected_skill_ids
    assert "diagnose-spark-job-failure" not in selection.selected_skill_ids


def test_skill_router_requires_all_declared_trigger_dimensions() -> None:
    router = _router()
    finding = _gate_finding("RC-2-02", "blocked")
    sheet = FactSheet(confirmed_facts=(_gate_status_fact(finding, status="blocked"),))

    selection = router.select(fact_sheet=sheet, bundle=_bundle(finding))

    assert "diagnose-gate-finding" in selection.selected_skill_ids
    assert "diagnose-heat-reconciliation" not in selection.selected_skill_ids


def test_skill_router_returns_empty_selection_when_nothing_matches() -> None:
    selection = _router().select(fact_sheet=FactSheet(), bundle=_bundle())

    assert selection.selected_skill_ids == ()
    assert selection.required_evidence_types == ()
    assert selection.reason == "没有匹配的 active Skill"


def _router() -> SkillRouter:
    skills_root = Path(__file__).resolve().parents[2] / "skills"
    return SkillRouter(SkillRegistry.discover(skills_root).list())


def _gate_finding(gate_id: str, status: str) -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="finding",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key=f"gate-1:{gate_id}",
        summary=f"{gate_id} {status}",
        payload={
            "gate_id": gate_id,
            "status": status,
        },
        scope=EvidenceScope(case_id="case-1", dt="2026-11-20"),
    )


def _gate_status_fact(finding: EvidenceItem, *, status: str) -> Fact:
    return Fact(
        fact_type="gate_status",
        statement=f"{finding.payload['gate_id']} 状态为 {status}",
        evidence_refs=(finding.evidence_id,),
        gate_ids=(str(finding.payload["gate_id"]),),
        payload={"status": status},
    )


def _bundle(*items: EvidenceItem) -> EvidenceBundle:
    return EvidenceBundle(
        bundle_id="bundle-0123456789abcdef01234567",
        case_id="case-1",
        collection_id="collection-1",
        status="complete",
        items=items,
        coverage=(),
        issues=(),
    )
