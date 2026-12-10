from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import date
from types import SimpleNamespace
from typing import Any

import pytest

import crt_agent.persistence.agent_models  # noqa: F401
from crt_agent.contracts.models import AgentCase
from crt_agent.persistence import Database
from crt_agent.persistence.agent_repository import AgentCaseRepository, AgentRunRepository
from crt_agent.persistence.database import Base
from crt_agent.service import runtime as service_runtime
from crt_agent.workflow import CrtAgentState


async def test_run_case_rejects_existing_run_id(monkeypatch: Any) -> None:
    database = _database()
    _create_run(database, run_id="run-1")
    graph = _FakeGraph()
    monkeypatch.setattr(service_runtime, "_open_agent_graph", _graph_context(graph, database))

    with pytest.raises(ValueError, match="已存在"):
        await service_runtime.run_case(
            service_runtime.AppSettings(),
            run_id="run-1",
            case=_case(),
        )

    assert graph.inputs == []


async def test_cancel_run_updates_checkpoint_and_run_record(monkeypatch: Any) -> None:
    database = _database()
    _create_run(database, run_id="run-1", status="running")
    state = CrtAgentState.initial(run_id="run-1", case=_case())
    state.control.status = "running"
    state.control.last_completed_node = "collect_evidence"
    graph = _FakeGraph(
        snapshot=SimpleNamespace(
            next=("prepare_semantic_context",),
            values=state.model_dump(mode="python"),
        )
    )
    monkeypatch.setattr(service_runtime, "_open_agent_graph", _graph_context(graph, database))

    cancelled = await service_runtime.cancel_run(
        service_runtime.AppSettings(),
        run_id="run-1",
        reason="operator cancelled",
    )

    assert cancelled is not None
    assert cancelled.control.status == "cancelled"
    assert cancelled.control.terminal_reason == "operator cancelled"
    assert graph.checkpoint_update is not None
    assert graph.checkpoint_update[2] == "collect_evidence"
    with database.session() as session:
        run = AgentRunRepository(session).get("run-1")
        assert run is not None
        assert run.status == "cancelled"
        assert run.finished_at is not None


async def test_pause_run_updates_checkpoint_and_run_record(monkeypatch: Any) -> None:
    database = _database()
    _create_run(database, run_id="run-1", status="running")
    state = CrtAgentState.initial(run_id="run-1", case=_case())
    state.control.status = "running"
    state.control.last_completed_node = "collect_evidence"
    graph = _FakeGraph(
        snapshot=SimpleNamespace(
            next=("prepare_semantic_context",),
            values=state.model_dump(mode="python"),
            tasks=(),
        )
    )
    monkeypatch.setattr(service_runtime, "_open_agent_graph", _graph_context(graph, database))

    paused = await service_runtime.pause_run(
        service_runtime.AppSettings(),
        run_id="run-1",
        reason="operator pause",
    )

    assert paused.control.status == "paused"
    assert paused.control.pause_requested
    with database.session() as session:
        run = AgentRunRepository(session).get("run-1")
        assert run is not None
        assert run.status == "paused"


async def test_failure_updates_checkpoint_issue_and_run_record(monkeypatch: Any) -> None:
    database = _database()
    _create_run(database, run_id="run-1", status="running")
    state = CrtAgentState.initial(run_id="run-1", case=_case())
    state.control.status = "running"
    state.control.current_node = "collect_evidence"
    state.control.last_completed_node = "create_case"
    graph = _FakeGraph(
        snapshot=SimpleNamespace(
            next=("collect_evidence",),
            values=state.model_dump(mode="python"),
            tasks=(),
        )
    )

    async def fake_failure_report(*args: object, **kwargs: object) -> str:
        return "report-failure"

    monkeypatch.setattr(service_runtime, "_persist_failure_report", fake_failure_report)

    await service_runtime._mark_run_failed(
        graph,  # type: ignore[arg-type]
        SimpleNamespace(database=database),  # type: ignore[arg-type]
        "run-1",
        {"configurable": {"thread_id": "run-1"}},
        RuntimeError("boom"),
    )

    assert graph.checkpoint_update is not None
    values = graph.checkpoint_update[1]
    assert isinstance(values, dict)
    assert values["control"].status == "failed"
    assert values["issues"][-1].code == "RUN_FAILED"
    with database.session() as session:
        run = AgentRunRepository(session).get("run-1")
        assert run is not None
        assert run.status == "failed"
        assert run.report_id == "report-failure"
        assert "boom" in (run.error_message or "")


def test_resume_payload_uses_probe_approval_decision() -> None:
    task = SimpleNamespace(
        interrupts=(
            SimpleNamespace(
                value={
                    "action": "cube_probe_approval",
                    "query_hash": "hash-1",
                }
            ),
        )
    )

    payload = service_runtime._resume_payload((task,), "approve", "looks good")

    assert payload == {"action": "approve", "reason": "looks good"}


def test_graph_result_strips_interrupt_metadata() -> None:
    state = CrtAgentState.initial(run_id="run-1", case=_case())
    result = {
        **state.model_dump(mode="python"),
        "__interrupt__": [SimpleNamespace(value={"action": "cube_probe_approval"})],
    }

    restored, interrupted = service_runtime._state_from_graph_result(result)

    assert interrupted
    assert restored.run_id == "run-1"


async def test_record_graph_interrupt_keeps_pending_checkpoint_untouched() -> None:
    database = _database()
    _create_run(database, run_id="run-1", status="running")
    state = CrtAgentState.initial(run_id="run-1", case=_case())
    state.control.status = "running"
    state.control.current_node = "run_probes"
    state.control.last_completed_node = "run_probes"
    graph = _FakeGraph()

    paused = await service_runtime._record_graph_interrupt(
        SimpleNamespace(database=database),  # type: ignore[arg-type]
        "run-1",
        state,
    )

    assert paused.control.status == "paused"
    assert graph.checkpoint_update is None
    with database.session() as session:
        run = AgentRunRepository(session).get("run-1")
        assert run is not None
        assert run.status == "paused"
        assert run.current_node == "run_probes"


class _FakeGraph:
    def __init__(self, *, snapshot: object | None = None) -> None:
        self.snapshot = snapshot
        self.inputs: list[object] = []
        self.checkpoint_update: tuple[object, object, str | None] | None = None

    async def ainvoke(self, input_value: object, *, config: object) -> object:
        self.inputs.append(input_value)
        return input_value

    async def aget_state(self, config: object) -> object | None:
        return self.snapshot

    async def aupdate_state(
        self,
        config: object,
        values: object,
        *,
        as_node: str | None = None,
    ) -> object:
        self.checkpoint_update = (config, values, as_node)
        return values


def _graph_context(graph: _FakeGraph, database: Database) -> Any:
    @asynccontextmanager
    async def context(settings: object) -> Any:
        yield graph, SimpleNamespace(database=database)

    return context


def _database() -> Database:
    database = Database("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(database.engine)
    return database


def _create_run(database: Database, *, run_id: str, status: str = "pending") -> None:
    case = _case()
    with database.session() as session:
        AgentCaseRepository(session).create(case)
        AgentRunRepository(session).create(
            run_id=run_id,
            case_id=case.case_id,
            status=status,
        )


def _case() -> AgentCase:
    return AgentCase(
        case_id="case-1",
        trigger_type="gate_run",
        target_dt=date(2026, 12, 9),
        gate_run_id="gate-1",
    )
