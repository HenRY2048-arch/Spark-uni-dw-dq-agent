from __future__ import annotations

from crt_agent.workflow import AgentNodes


def test_agent_nodes_exposes_the_complete_logical_node_set() -> None:
    names = {name for name in dir(AgentNodes) if not name.startswith("_")}

    assert {
        "create_case",
        "collect_evidence",
        "prepare_semantic_context",
        "build_fact_sheet",
        "resolve_skills",
        "assess_sufficiency",
        "run_probes",
        "run_analysis",
        "validate_analysis",
        "render_report",
        "persist_result",
    }.issubset(names)
