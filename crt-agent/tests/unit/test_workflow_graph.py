from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from crt_agent.contracts.models import SufficiencyResult
from crt_agent.workflow import CrtAgentState, build_agent_graph, route_after_sufficiency
from crt_agent.workflow.state import RunControlState, SufficiencyState


def test_route_after_sufficiency_returns_domain_route() -> None:
    state = CrtAgentState.initial(run_id="run-1")
    state.sufficiency = SufficiencyState(
        result=SufficiencyResult(route="analysis_ready"),
    )

    assert route_after_sufficiency(state) == "analysis_ready"


def test_route_after_sufficiency_requires_result() -> None:
    with pytest.raises(ValueError, match="缺少 SufficiencyResult"):
        route_after_sufficiency(CrtAgentState.initial(run_id="run-1"))


async def test_graph_facts_only_path_skips_analysis() -> None:
    nodes = _FakeNodes(["facts_only"])
    graph = build_agent_graph(nodes=nodes, checkpointer=InMemorySaver())  # type: ignore[arg-type]

    result = await graph.ainvoke(
        CrtAgentState.initial(run_id="run-1"),
        config={"configurable": {"thread_id": "thread-1"}},
    )

    assert nodes.calls == [
        "create_case",
        "collect_evidence",
        "prepare_semantic_context",
        "build_fact_sheet",
        "resolve_skills",
        "assess_sufficiency",
        "render_report",
        "persist_result",
    ]
    assert result["report"].draft is None


async def test_graph_analysis_path_calls_llm_nodes_and_validation() -> None:
    nodes = _FakeNodes(["analysis_ready"])
    graph = build_agent_graph(nodes=nodes, checkpointer=InMemorySaver())  # type: ignore[arg-type]

    await graph.ainvoke(
        CrtAgentState.initial(run_id="run-1"),
        config={"configurable": {"thread_id": "thread-1"}},
    )

    assert nodes.calls[-5:] == [
        "assess_sufficiency",
        "run_analysis",
        "validate_analysis",
        "render_report",
        "persist_result",
    ]


async def test_graph_probe_path_rebuilds_facts_and_runs_sufficiency_once_more() -> None:
    nodes = _FakeNodes(["needs_probe", "facts_only"])
    graph = build_agent_graph(nodes=nodes, checkpointer=InMemorySaver())  # type: ignore[arg-type]

    await graph.ainvoke(
        CrtAgentState.initial(run_id="run-1"),
        config={"configurable": {"thread_id": "thread-1"}},
    )

    assert nodes.calls == [
        "create_case",
        "collect_evidence",
        "prepare_semantic_context",
        "build_fact_sheet",
        "resolve_skills",
        "assess_sufficiency",
        "run_probes",
        "build_fact_sheet",
        "resolve_skills",
        "assess_sufficiency",
        "render_report",
        "persist_result",
    ]


async def test_graph_checkpoint_accepts_cancelled_control_update() -> None:
    nodes = _FakeNodes(["facts_only"])
    graph = build_agent_graph(nodes=nodes, checkpointer=InMemorySaver())  # type: ignore[arg-type]
    config = {"configurable": {"thread_id": "thread-cancel"}}
    await graph.ainvoke(CrtAgentState.initial(run_id="run-1"), config=config)
    snapshot = await graph.aget_state(config)
    state = CrtAgentState.model_validate(snapshot.values)
    now = datetime.now(UTC)
    control = RunControlState.model_validate(
        {
            **state.control.model_dump(),
            "status": "cancelled",
            "cancel_requested": True,
            "terminal_reason": "test cancel",
            "finished_at": now,
        }
    )

    await graph.aupdate_state(
        config,
        {"control": control, "updated_at": now},
        as_node=state.control.last_completed_node,
    )

    restored = await graph.aget_state(config)
    cancelled = CrtAgentState.model_validate(restored.values)
    assert cancelled.control.status == "cancelled"
    assert cancelled.control.terminal_reason == "test cancel"


async def test_graph_pauses_at_next_node_and_resumes_from_interrupt() -> None:
    nodes = _FakeNodes(["facts_only"])
    graph = build_agent_graph(nodes=nodes, checkpointer=InMemorySaver())  # type: ignore[arg-type]
    config = {"configurable": {"thread_id": "thread-pause"}}
    state = CrtAgentState.initial(run_id="run-1")
    state.control.status = "paused"
    state.control.pause_requested = True

    interrupted = await graph.ainvoke(state, config=config)

    assert "__interrupt__" in interrupted
    assert nodes.calls == ["create_case"]

    await graph.ainvoke(
        Command(resume={"action": "resume"}),
        config=config,
    )

    assert nodes.calls[-1] == "persist_result"
    assert "collect_evidence" in nodes.calls


async def test_graph_observes_service_side_pause_status() -> None:
    nodes = _FakeNodes(["facts_only"])
    nodes.external_status = "paused"
    graph = build_agent_graph(nodes=nodes, checkpointer=InMemorySaver())  # type: ignore[arg-type]
    config = {"configurable": {"thread_id": "thread-external-pause"}}

    interrupted = await graph.ainvoke(CrtAgentState.initial(run_id="run-1"), config=config)

    assert "__interrupt__" in interrupted
    assert nodes.calls == ["create_case"]

    nodes.external_status = "running"
    await graph.ainvoke(Command(resume={"action": "resume"}), config=config)
    assert nodes.calls[-1] == "persist_result"


class _FakeNodes:
    def __init__(
        self,
        routes: list[Literal["facts_only", "stop", "analysis_ready", "needs_probe"]],
    ) -> None:
        self._routes = iter(routes)
        self.calls: list[str] = []
        self.external_status: str | None = None

    def read_run_status(self, run_id: str) -> str | None:
        return self.external_status

    def create_case(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "create_case")

    async def collect_evidence(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "collect_evidence")

    async def prepare_semantic_context(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "prepare_semantic_context")

    async def build_fact_sheet(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "build_fact_sheet")

    async def resolve_skills(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "resolve_skills")

    async def assess_sufficiency(self, state: CrtAgentState) -> CrtAgentState:
        route = next(self._routes)
        state.sufficiency.result = SufficiencyResult(route=route)
        return self._finish(state, "assess_sufficiency")

    async def run_probes(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "run_probes")

    async def run_analysis(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "run_analysis")

    async def validate_analysis(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "validate_analysis")

    async def render_report(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "render_report")

    async def persist_result(self, state: CrtAgentState) -> CrtAgentState:
        return self._finish(state, "persist_result")

    def _finish(self, state: CrtAgentState, node: str) -> CrtAgentState:
        self.calls.append(node)
        state.control.current_node = node
        state.control.last_completed_node = node
        return state
