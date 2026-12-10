from __future__ import annotations

from crt_agent.workflow import AgentNodes
from crt_agent.workflow.nodes import _humanize_limitation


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


def test_lineage_limitation_is_rendered_as_plain_language() -> None:
    message = (
        "必需来源 lineage 状态为 partial：OpenLineage 生产端 Spark-shell 状态为 stopped，"
        "application=local-1796876531142"
    )

    rendered = _humanize_limitation(message)

    assert "运行血缘证据不完整" in rendered
    assert "后台 Spark 会话没有正常结束" in rendered
    assert "application=" not in rendered
    assert "OpenLineage" not in rendered
