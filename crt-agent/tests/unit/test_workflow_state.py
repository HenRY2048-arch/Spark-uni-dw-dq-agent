from __future__ import annotations

from datetime import date

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from pydantic import ValidationError

from crt_agent.contracts.models import AgentCase, SufficiencyResult
from crt_agent.providers.probe import CubeQuery
from crt_agent.workflow.state import (
    CrtAgentState,
    CubeProbeState,
    EvidenceState,
    ProbeState,
    StateIssue,
)


def test_initial_state_has_single_root_and_nested_defaults():
    case = AgentCase(
        case_id="case-1",
        trigger_type="gate_run",
        target_dt=date(2026, 11, 20),
        gate_run_id="gate-1",
    )
    state = CrtAgentState.initial(run_id="run-1", case=case)

    assert state.schema_version == "crt-agent-state-v1"
    assert state.case == case
    assert state.control.status == "pending"
    assert state.evidence.bundle_revision == 0
    assert state.probes.probe_round == 0
    assert not state.probes.attempted


def test_state_round_trips_with_nested_domain_models():
    state = CrtAgentState.initial(run_id="run-1")
    state.evidence = EvidenceState(
        collection_id="collection-1",
        current_bundle_id="bundle-0123456789abcdef01234567",
        bundle_revision=1,
    )
    state.sufficiency.result = SufficiencyResult(route="needs_probe")
    state.probes = ProbeState(
        probe_round=1,
        status="completed",
        requested_probe_ids=("orphan-leave-sample",),
        completed_probe_ids=("orphan-leave-sample",),
        execution_ids=("probe-1",),
        cube=CubeProbeState(
            capability_id="cube.consume_pairing_orphans",
            stage="approval_pending",
            query=CubeQuery(dimensions=["consume_pairing_orphans.leave_event_id"]),
            query_hash="hash-1",
            approval_status="pending",
        ),
    )
    state.issues = (
        StateIssue(
            code="TEST_WARNING",
            message="测试问题",
            node="assess_sufficiency",
            severity="warning",
        ),
    )

    restored = CrtAgentState.model_validate_json(state.model_dump_json())

    assert restored.evidence.current_bundle_id == state.evidence.current_bundle_id
    assert restored.sufficiency.result is not None
    assert restored.sufficiency.result.route == "needs_probe"
    assert restored.probes.attempted
    assert restored.probes.cube is not None
    assert restored.probes.cube.stage == "approval_pending"
    assert restored.issues[0].message == "测试问题"


def test_state_rejects_undeclared_top_level_fields():
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        CrtAgentState.model_validate({"run_id": "run-1", "unexpected": True})


def test_probe_round_is_limited_to_the_single_agreed_round():
    with pytest.raises(ValidationError, match="less than or equal to 1"):
        ProbeState(probe_round=2)


async def test_state_compiles_and_runs_with_langgraph_pydantic_schema():
    def prepare(state: CrtAgentState) -> CrtAgentState:
        state.control.status = "running"
        state.control.current_node = "prepare"
        state.control.last_completed_node = "prepare"
        return state

    builder = StateGraph(CrtAgentState)
    builder.add_node("prepare", prepare)
    builder.add_edge(START, "prepare")
    builder.add_edge("prepare", END)
    graph = builder.compile(checkpointer=InMemorySaver())

    output = await graph.ainvoke(
        CrtAgentState.initial(run_id="run-1"),
        config={"configurable": {"thread_id": "thread-1"}},
    )
    restored = CrtAgentState.model_validate(output)

    assert restored.control.status == "running"
    assert restored.control.last_completed_node == "prepare"
