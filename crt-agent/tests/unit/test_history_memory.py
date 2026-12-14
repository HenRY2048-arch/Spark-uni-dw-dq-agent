from __future__ import annotations

from datetime import date

import pytest

from crt_agent.contracts.models import (
    AgentCase,
    AgentRunReport,
    AnalysisClaim,
    CheckRecommendation,
    Fact,
    FactSheet,
    SkillSelection,
    SufficiencyResult,
)
from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
)
from crt_agent.memory import HistoryMemoryStore, HistorySearchContext, HistorySearchQuery


def test_candidate_is_retrievable_only_after_review(tmp_path) -> None:
    store = HistoryMemoryStore(tmp_path / "history.sqlite3")
    report, bundle, evidence_id = _report_and_bundle()

    candidate = store.project_report(
        report,
        bundle,
        source_run_id="run-history-1",
        report_json_ref="local/reports/run-history-1/report.json",
    )
    context = HistorySearchContext(
        current_case_id="case-current",
        gate_versions={"IV-1-03": "gate-v2"},
        fact_types=("gate_status",),
    )

    assert candidate.resolution_status == "candidate"
    assert (
        store.search(
            HistorySearchQuery(query="跨会话 enter"),
            context=context,
        )
        == ()
    )

    reviewed = store.review(
        candidate.history_case_id,
        status="root_cause_confirmed",
        reviewer="henry",
        summary="session_id mismatch with matching cross-session enter",
        root_cause="enter 与 leave 的 session 键错配",
        useful_checks=("只读回查跨会话 enter",),
        eliminated_hypotheses=("enter 事件整体丢失",),
    )
    cards = store.search(
        HistorySearchQuery(query="跨会话 enter", gate_ids=("IV-1-03",)),
        context=context,
        using_run_id="run-current",
    )
    usage = store.list_usage("run-current")

    assert reviewed.usable_for_root_cause
    assert len(cards) == 1
    assert cards[0].history_case_id == candidate.history_case_id
    assert cards[0].root_cause == "enter 与 leave 的 session 键错配"
    assert cards[0].usable_for_root_cause
    assert cards[0].useful_checks == ("只读回查跨会话 enter",)
    assert cards[0].eliminated_hypotheses == ("enter 事件整体丢失",)
    assert cards[0].evidence_quality["lineage"]["event_count"] == 0
    assert len(usage) == 1
    assert usage[0].returned_count == 1
    assert usage[0].returned_case_ids == (candidate.history_case_id,)
    assert evidence_id not in cards[0].model_dump_json()


def test_search_enforces_gate_version_and_contract_compatibility(tmp_path) -> None:
    store = HistoryMemoryStore(tmp_path / "history.sqlite3")
    report, bundle, _ = _report_and_bundle()
    candidate = store.project_report(
        report,
        bundle,
        source_run_id="run-history-1",
    )
    store.review(
        candidate.history_case_id,
        status="reviewed",
        reviewer="henry",
        useful_checks=("只读回查跨会话 enter",),
    )

    query = HistorySearchQuery(query="跨会话 enter", gate_ids=("IV-1-03",))
    assert (
        store.search(
            query,
            context=HistorySearchContext(
                current_case_id="case-new-version",
                gate_versions={"IV-1-03": "gate-v3"},
                fact_types=("gate_status",),
            ),
        )
        == ()
    )
    assert (
        store.search(
            query,
            context=HistorySearchContext(
                current_case_id="case-new-contract",
                gate_versions={"IV-1-03": "gate-v2"},
                fact_types=("gate_status",),
                contract_hash="different-contract",
            ),
        )
        == ()
    )


def test_reprojection_preserves_reviewed_lessons(tmp_path) -> None:
    store = HistoryMemoryStore(tmp_path / "history.sqlite3")
    report, bundle, _ = _report_and_bundle()
    candidate = store.project_report(report, bundle, source_run_id="run-history-1")
    store.review(
        candidate.history_case_id,
        status="reviewed",
        reviewer="henry",
        useful_checks=("人工复核后保留的检查",),
        eliminated_hypotheses=("人工排除的假设",),
    )

    store.project_report(report, bundle, source_run_id="run-history-1")
    restored = store.get(candidate.history_case_id)
    cards = store.search(
        HistorySearchQuery(query="人工排除的假设"),
        context=HistorySearchContext(
            current_case_id="case-current",
            gate_versions={"IV-1-03": "gate-v2"},
            fact_types=("gate_status",),
        ),
    )

    assert restored.resolution_status == "reviewed"
    assert restored.reviewer == "henry"
    assert len(cards) == 1
    assert "人工复核后保留的检查" in cards[0].useful_checks
    assert cards[0].eliminated_hypotheses == ("人工排除的假设",)


def test_confirmed_review_requires_root_cause(tmp_path) -> None:
    store = HistoryMemoryStore(tmp_path / "history.sqlite3")
    report, bundle, _ = _report_and_bundle()
    candidate = store.project_report(report, bundle, source_run_id="run-history-1")

    with pytest.raises(ValueError, match="root_cause"):
        store.review(
            candidate.history_case_id,
            status="root_cause_confirmed",
            reviewer="henry",
        )


def test_tool_usage_records_zero_result_calls(tmp_path) -> None:
    store = HistoryMemoryStore(tmp_path / "history.sqlite3")
    cards = store.search(
        HistorySearchQuery(query="不存在的同类问题"),
        context=HistorySearchContext(
            current_case_id="case-current",
            gate_versions={"IV-1-03": "gate-v2"},
            fact_types=("gate_status",),
        ),
        using_run_id="run-empty",
    )

    assert cards == ()
    usage = store.list_usage("run-empty")
    assert len(usage) == 1
    assert usage[0].returned_count == 0
    assert usage[0].returned_case_ids == ()


def _report_and_bundle() -> tuple[AgentRunReport, EvidenceBundle, str]:
    case = AgentCase(
        case_id="case-history-1",
        trigger_type="gate_run",
        target_dt=date(2026, 12, 15),
        gate_run_id="gate-history-1",
        pipeline_run_id="pipeline-history-1",
    )
    evidence = EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="finding",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key="gate-history-1:IV-1-03",
        summary="IV-1-03 blocked",
        payload={"status": "blocked"},
        scope=EvidenceScope(
            case_id=case.case_id,
            dt="2026-12-15",
            run_ids={"gate": case.gate_run_id},
            dataset_ids=("dwd.consume",),
        ),
        contract_hash="contract-v2",
    )
    gate_fact = Fact(
        fact_id="fact-gate",
        fact_type="gate_status",
        statement="IV-1-03 blocked，存在 orphan consume",
        evidence_refs=(evidence.evidence_id,),
        gate_ids=("IV-1-03",),
        dataset_ids=("dwd.consume",),
        payload={
            "policy_version": "gate-v2",
            "status": "blocked",
            "action": "G0",
            "detail": "orphan=7",
            "level": 1,
            "gate_class": "IV",
        },
    )
    fact_sheet = FactSheet(
        confirmed_facts=(gate_fact,),
        evidence_refs=(evidence.evidence_id,),
    )
    report = AgentRunReport(
        report_id="report-history-1",
        report_type="analysis",
        authority="facts_and_hypotheses",
        case=case,
        bundle_id="bundle-history",
        fact_sheet=fact_sheet,
        skill_selection=SkillSelection(selected_skill_ids=("diagnose-consume-pairing",)),
        sufficiency=SufficiencyResult(route="analysis_ready"),
        analysis_claims=(
            AnalysisClaim(
                kind="hypothesis",
                statement="可能是 session 键错配",
                evidence_refs=(evidence.evidence_id,),
            ),
        ),
        check_recommendations=(
            CheckRecommendation(
                statement="只读回查跨会话 enter",
                evidence_refs=(evidence.evidence_id,),
            ),
        ),
        evidence_refs=(evidence.evidence_id,),
        contract_hash="contract-v2",
    )
    bundle = EvidenceBundle(
        bundle_id="bundle-history",
        case_id=case.case_id,
        collection_id="collection-history",
        status="complete",
        items=(evidence,),
        coverage=(),
        issues=(),
    )
    return report, bundle, evidence.evidence_id
