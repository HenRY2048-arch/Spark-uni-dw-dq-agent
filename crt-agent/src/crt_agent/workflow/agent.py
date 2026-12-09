"""CRT Agent 的 LangGraph 拓扑。

本模块只负责节点注册、固定边和条件边。节点内部如何读取证据、生成事实、
调用 LLM 或持久化报告仍由 ``AgentNodes`` 和各领域模块负责。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import interrupt

from .nodes import AgentNodes
from .state import CrtAgentState


def route_after_sufficiency(state: CrtAgentState) -> str:
    """返回 ``assess_sufficiency`` 之后允许进入的下一节点。

    路由只消费确定性领域结果，不在图中再次判断 Gate、Skill 或证据内容。
    """

    result = state.sufficiency.result
    if result is None:
        raise ValueError("缺少 SufficiencyResult，无法选择后继节点")
    return result.route


def build_agent_graph(
    *,
    nodes: AgentNodes,
    checkpointer: BaseCheckpointSaver[Any],
) -> CompiledStateGraph[CrtAgentState, Any, CrtAgentState, CrtAgentState]:
    """构建并编译带持久化 checkpointer 的 CRT Agent 图。"""

    builder = StateGraph[CrtAgentState, Any, CrtAgentState, CrtAgentState](CrtAgentState)

    # 11 个逻辑节点是持久化拓扑契约，名称不得随意变化。
    builder.add_node("create_case", nodes.create_case)
    status_reader = getattr(nodes, "read_run_status", None)
    builder.add_node(
        "collect_evidence",
        _guarded("collect_evidence", nodes.collect_evidence, status_reader),
    )
    builder.add_node(
        "prepare_semantic_context",
        _guarded("prepare_semantic_context", nodes.prepare_semantic_context, status_reader),
    )
    builder.add_node(
        "build_fact_sheet",
        _guarded("build_fact_sheet", nodes.build_fact_sheet, status_reader),
    )
    builder.add_node(
        "resolve_skills",
        _guarded("resolve_skills", nodes.resolve_skills, status_reader),
    )
    builder.add_node(
        "assess_sufficiency",
        _guarded("assess_sufficiency", nodes.assess_sufficiency, status_reader),
    )
    builder.add_node("run_probes", _guarded("run_probes", nodes.run_probes, status_reader))
    builder.add_node("run_analysis", _guarded("run_analysis", nodes.run_analysis, status_reader))
    builder.add_node(
        "validate_analysis",
        _guarded("validate_analysis", nodes.validate_analysis, status_reader),
    )
    builder.add_node(
        "render_report",
        _guarded("render_report", nodes.render_report, status_reader),
    )
    builder.add_node(
        "persist_result",
        _guarded("persist_result", nodes.persist_result, status_reader),
    )

    builder.add_edge(START, "create_case")
    builder.add_edge("create_case", "collect_evidence")
    builder.add_edge("collect_evidence", "prepare_semantic_context")
    builder.add_edge("prepare_semantic_context", "build_fact_sheet")
    builder.add_edge("build_fact_sheet", "resolve_skills")
    builder.add_edge("resolve_skills", "assess_sufficiency")

    # facts_only 与 stop 都需要通过报告保留审计证据，因此汇聚到同一节点。
    builder.add_conditional_edges(
        "assess_sufficiency",
        route_after_sufficiency,
        {
            "facts_only": "render_report",
            "stop": "render_report",
            "analysis_ready": "run_analysis",
            "needs_probe": "run_probes",
        },
    )

    builder.add_edge("run_analysis", "validate_analysis")
    builder.add_edge("validate_analysis", "render_report")

    # Probe 只补充证据；语义上下文不变，所以从重建事实继续。
    builder.add_edge("run_probes", "build_fact_sheet")

    builder.add_edge("render_report", "persist_result")
    builder.add_edge("persist_result", END)

    return builder.compile(
        checkpointer=checkpointer,
        name="crt-agent",
    )


def _guarded(
    node_name: str,
    node: Callable[[CrtAgentState], Awaitable[CrtAgentState]],
    status_reader: Callable[[str], str | None] | None,
) -> Any:
    """Wrap a node with cooperative pause/cancel checks at its entry."""

    async def guarded(state: CrtAgentState) -> CrtAgentState:
        if not _apply_control_request(state, node_name, status_reader):
            return state
        return await node(state)

    return guarded


def _apply_control_request(
    state: CrtAgentState,
    node_name: str,
    status_reader: Callable[[str], str | None] | None,
) -> bool:
    """Return whether the wrapped node should execute."""

    control = state.control
    external_status = status_reader(state.run_id) if status_reader is not None else None
    if external_status == "cancelled":
        control.cancel_requested = True
    elif external_status == "paused":
        control.pause_requested = True

    if control.cancel_requested:
        now = datetime.now(UTC)
        control.status = "cancelled"
        control.terminal_reason = control.terminal_reason or "cancel requested"
        control.finished_at = now
        state.updated_at = now
        return False

    if not control.pause_requested:
        return True

    resume_value = interrupt(
        {
            "action": "pause",
            "node": node_name,
            "run_id": state.run_id,
            "reason": control.terminal_reason,
        }
    )
    if isinstance(resume_value, dict) and resume_value.get("action") == "cancel":
        now = datetime.now(UTC)
        control.status = "cancelled"
        control.cancel_requested = True
        control.terminal_reason = str(resume_value.get("reason") or "cancel requested")
        control.finished_at = now
        state.updated_at = now
        return False

    control.pause_requested = False
    control.status = "running"
    control.terminal_reason = None
    state.updated_at = datetime.now(UTC)
    return True
