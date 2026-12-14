"""CLI/服务层对 Agent 图的装配与执行入口。"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Command

from crt_agent.analysis import (
    ClaimGenerator,
    CubeProbeQueryGenerator,
    CubeProbeSampleMatcher,
    SkillRegistry,
)
from crt_agent.config import AppSettings
from crt_agent.contracts.models import (
    AgentCase,
    AgentRunReport,
    FactSheet,
    SufficiencyResult,
)
from crt_agent.evidence.factory import EvidenceRuntime, build_evidence_runtime
from crt_agent.evidence.models import IssueSeverity
from crt_agent.evidence.store import SeaweedEvidenceStore
from crt_agent.llm.factory import build_llm_from_settings
from crt_agent.memory import HistoryMemoryStore, HistoryMemoryTool
from crt_agent.persistence import build_object_store
from crt_agent.persistence.agent_models import AgentRunRecord
from crt_agent.persistence.agent_repository import AgentReportRepository, AgentRunRepository
from crt_agent.providers.probe import CUBE_PROBE_CAPABILITIES
from crt_agent.report.writer import ReportSection, write_report_bundle
from crt_agent.workflow import (
    AgentNodes,
    CrtAgentState,
    async_postgres_checkpointer_with_migrations,
    build_agent_graph,
)
from crt_agent.workflow.state import RunControlState, StateIssue

AgentGraph = CompiledStateGraph[CrtAgentState, Any, CrtAgentState, CrtAgentState]


@asynccontextmanager
async def _open_agent_graph(
    settings: AppSettings,
) -> AsyncIterator[tuple[AgentGraph, EvidenceRuntime]]:
    """装配图所需依赖，并管理证据客户端和 checkpointer 的生命周期。"""

    evidence_runtime = await build_evidence_runtime(settings)
    try:
        object_store = build_object_store(settings)
        skill_registry = SkillRegistry.discover(settings.skills_dir)
        llm = build_llm_from_settings(settings)
        history_memory = HistoryMemoryStore(settings.history_memory_path)
        claim_generator = (
            ClaimGenerator(
                llm,
                max_attempts=settings.llm_max_attempts,
                history_tool=HistoryMemoryTool(history_memory),
            )
            if llm is not None
            else None
        )
        cube_query_generator = (
            CubeProbeQueryGenerator(llm, max_attempts=settings.llm_max_attempts)
            if llm is not None
            else None
        )
        cube_sample_matcher = (
            CubeProbeSampleMatcher(llm, max_attempts=settings.llm_max_attempts)
            if llm is not None
            else None
        )
        nodes = AgentNodes(
            evidence_runtime=evidence_runtime,
            evidence_store=SeaweedEvidenceStore(object_store),
            database=evidence_runtime.database,
            skill_registry=skill_registry,
            claim_generator=claim_generator,
            object_store=object_store,
            cube_client=evidence_runtime.cube_client,
            cube_capabilities=CUBE_PROBE_CAPABILITIES,
            cube_query_generator=cube_query_generator,
            cube_sample_matcher=cube_sample_matcher,
            history_memory=history_memory,
        )
        async with async_postgres_checkpointer_with_migrations(settings) as checkpointer:
            yield (
                build_agent_graph(nodes=nodes, checkpointer=checkpointer),
                evidence_runtime,
            )
    finally:
        await evidence_runtime.close()


async def run_case(
    settings: AppSettings,
    *,
    run_id: str,
    case: AgentCase,
) -> CrtAgentState:
    """创建并执行一次新的 Agent Run。"""

    config = _thread_config(run_id)
    async with _open_agent_graph(settings) as (graph, runtime):
        _ensure_run_absent(runtime, run_id)
        try:
            result = await graph.ainvoke(
                CrtAgentState.initial(run_id=run_id, case=case),
                config=config,
            )
            state, interrupted = _state_from_graph_result(result)
            if interrupted:
                return await _record_graph_interrupt(
                    runtime,
                    run_id,
                    state,
                )
        except Exception as exc:
            await _mark_run_failed(graph, runtime, run_id, config, exc)
            raise
    return state


async def resume_run(
    settings: AppSettings,
    *,
    run_id: str,
    probe_decision: str | None = None,
    reason: str = "",
) -> CrtAgentState:
    """从 PostgreSQL checkpoint 恢复一次未完成运行。"""

    config = _thread_config(run_id)
    async with _open_agent_graph(settings) as (graph, runtime):
        run = _require_run(runtime, run_id)
        if run.status in {"completed", "cancelled"}:
            raise ValueError(f"Agent run {run_id} 已处于终态 {run.status}")

        snapshot = await graph.aget_state(config)
        if snapshot is None or not snapshot.next:
            raise ValueError(f"Agent run {run_id} 没有可恢复的 checkpoint")

        _set_run_running(runtime, run_id)
        try:
            resume_payload = _resume_payload(snapshot.tasks, probe_decision, reason)
            resume_input: Command[Any] | None = (
                Command(resume=resume_payload) if resume_payload is not None else None
            )
            result = await graph.ainvoke(resume_input, config=config)
            state, interrupted = _state_from_graph_result(result)
            if interrupted:
                return await _record_graph_interrupt(
                    runtime,
                    run_id,
                    state,
                )
        except Exception as exc:
            await _mark_run_failed(graph, runtime, run_id, config, exc)
            raise
    return state


def _state_from_graph_result(result: object) -> tuple[CrtAgentState, bool]:
    """Convert a LangGraph result into root state and interrupt presence."""

    if isinstance(result, CrtAgentState):
        return result, False
    if not isinstance(result, Mapping):
        raise TypeError(f"Unexpected LangGraph result type: {type(result).__name__}")
    payload = dict(result)
    interrupts = payload.pop("__interrupt__", None)
    state = CrtAgentState.model_validate(payload)
    return state, bool(interrupts)


async def _record_graph_interrupt(
    runtime: EvidenceRuntime,
    run_id: str,
    state: CrtAgentState,
) -> CrtAgentState:
    """Persist an interrupt as a resumable paused run instead of a CLI failure."""

    now = datetime.now(UTC)
    node = state.control.current_node or state.control.last_completed_node or "runtime"
    control = RunControlState.model_validate(
        {
            **state.control.model_dump(),
            "status": "paused",
            "current_node": node,
            "terminal_reason": "graph interrupt",
            "finished_at": None,
        }
    )
    state = state.model_copy(update={"control": control, "updated_at": now})
    with runtime.database.session() as session:
        AgentRunRepository(session).update(
            run_id,
            status="paused",
            current_node=node,
        )
    return state


def _resume_payload(
    tasks: object,
    probe_decision: str | None,
    reason: str,
) -> dict[str, str] | None:
    task_values = tasks if isinstance(tasks, tuple) else ()
    for task in task_values:
        interrupts = getattr(task, "interrupts", ())
        for item in interrupts:
            value = getattr(item, "value", None)
            if isinstance(value, dict) and value.get("action") == "cube_probe_approval":
                action = probe_decision or "reject"
                if action not in {"approve", "reject", "regenerate"}:
                    raise ValueError("--probe-decision 必须是 approve|reject|regenerate")
                return {"action": action, "reason": reason}
    for task in task_values:
        if getattr(task, "interrupts", ()):
            return {"action": "resume", "reason": reason}
    return None


async def pause_run(
    settings: AppSettings,
    *,
    run_id: str,
    reason: str,
) -> CrtAgentState:
    """Request a cooperative pause at the next node boundary."""

    config = _thread_config(run_id)
    async with _open_agent_graph(settings) as (graph, runtime):
        run = _require_run(runtime, run_id)
        if run.status in {"completed", "failed", "cancelled"}:
            raise ValueError(f"Agent run {run_id} 处于不可暂停状态 {run.status}")

        snapshot = await graph.aget_state(config)
        if snapshot is None:
            raise ValueError(f"Agent run {run_id} 没有 checkpoint")
        state = CrtAgentState.model_validate(snapshot.values)
        now = datetime.now(UTC)
        control = RunControlState.model_validate(
            {
                **state.control.model_dump(),
                "status": "paused",
                "pause_requested": True,
                "terminal_reason": reason,
            }
        )
        await graph.aupdate_state(
            config,
            {"control": control, "updated_at": now},
            as_node=state.control.last_completed_node,
        )
        state = state.model_copy(update={"control": control, "updated_at": now})

        with runtime.database.session() as session:
            AgentRunRepository(session).update(run_id, status="paused")
    return state


async def cancel_run(
    settings: AppSettings,
    *,
    run_id: str,
    reason: str,
) -> CrtAgentState | None:
    """把未完成的运行标记为取消，并尽可能同步更新 checkpoint 中的控制状态。"""

    config = _thread_config(run_id)
    async with _open_agent_graph(settings) as (graph, runtime):
        run = _require_run(runtime, run_id)
        if run.status in {"completed", "cancelled"}:
            raise ValueError(f"Agent run {run_id} 已处于终态 {run.status}")

        snapshot = await graph.aget_state(config)
        state: CrtAgentState | None = None
        if snapshot is not None:
            state = CrtAgentState.model_validate(snapshot.values)
            now = datetime.now(UTC)
            control = RunControlState.model_validate(
                {
                    **state.control.model_dump(),
                    "status": "cancelled",
                    "cancel_requested": True,
                    "terminal_reason": reason,
                    "finished_at": now,
                }
            )
            await graph.aupdate_state(
                config,
                {"control": control, "updated_at": now},
                as_node=state.control.last_completed_node,
            )
            state = state.model_copy(update={"control": control, "updated_at": now})

        with runtime.database.session() as session:
            AgentRunRepository(session).update(
                run_id,
                status="cancelled",
                error_message=reason,
                finished=True,
            )
    return state


def _thread_config(run_id: str) -> RunnableConfig:
    return {"configurable": {"thread_id": run_id}}


def _require_run(
    runtime: EvidenceRuntime,
    run_id: str,
) -> AgentRunRecord:
    with runtime.database.session() as session:
        run = AgentRunRepository(session).get(run_id)
    if run is None:
        raise ValueError(f"未知 Agent run：{run_id}")
    return run


def _set_run_running(runtime: EvidenceRuntime, run_id: str) -> None:
    with runtime.database.session() as session:
        AgentRunRepository(session).update(run_id, status="running")


def _ensure_run_absent(runtime: EvidenceRuntime, run_id: str) -> None:
    with runtime.database.session() as session:
        if AgentRunRepository(session).get(run_id) is not None:
            raise ValueError(f"Agent run {run_id} 已存在；请使用 resume 或新的 run_id")


async def _mark_run_failed(
    graph: AgentGraph,
    runtime: EvidenceRuntime,
    run_id: str,
    config: RunnableConfig,
    exc: Exception,
) -> None:
    error_message = f"{type(exc).__name__}: {exc}"
    failed_state: CrtAgentState | None = None
    failed_at = datetime.now(UTC)
    try:
        snapshot = await graph.aget_state(config)
        if snapshot is not None:
            state = CrtAgentState.model_validate(snapshot.values)
            node = state.control.current_node or state.control.last_completed_node or "runtime"
            issue = StateIssue(
                code="RUN_FAILED",
                message=error_message,
                node=node,
                severity=IssueSeverity.ERROR,
            )
            control = RunControlState.model_validate(
                {
                    **state.control.model_dump(),
                    "status": "failed",
                    "terminal_reason": error_message,
                    "finished_at": failed_at,
                }
            )
            await graph.aupdate_state(
                config,
                {
                    "control": control,
                    "issues": (*state.issues, issue),
                    "updated_at": failed_at,
                },
                as_node=state.control.last_completed_node,
            )
            failed_state = state.model_copy(
                update={
                    "control": control,
                    "issues": (*state.issues, issue),
                    "updated_at": failed_at,
                }
            )
    except Exception:
        # 运行索引仍必须落下失败状态；checkpoint 更新失败不能覆盖原始异常。
        pass

    report_id = (
        await _persist_failure_report(runtime, failed_state, error_message, failed_at)
        if failed_state is not None
        else None
    )
    with runtime.database.session() as session:
        repository = AgentRunRepository(session)
        if repository.get(run_id) is not None:
            repository.update(
                run_id,
                status="failed",
                report_id=report_id,
                error_message=error_message,
                finished=True,
            )


async def _persist_failure_report(
    runtime: EvidenceRuntime,
    state: CrtAgentState,
    error_message: str,
    failed_at: datetime,
) -> str | None:
    """Persist a stable system-diagnostic report even when graph execution fails."""

    if state.case is None:
        return None
    report_id = (
        f"report-{uuid.uuid5(uuid.NAMESPACE_URL, f'crt-agent-failure:{state.run_id}').hex[:16]}"
    )
    bundle_id = state.evidence.current_bundle_id or "unavailable"
    report = AgentRunReport(
        report_id=report_id,
        report_type="failed",
        authority="system_diagnostic",
        case=state.case,
        bundle_id=bundle_id,
        fact_sheet=state.facts.sheet or FactSheet(),
        skill_selection=state.skills.selection,
        sufficiency=state.sufficiency.result
        or SufficiencyResult(
            route="stop",
            reason="Agent run failed before sufficiency assessment",
        ),
        limitations=tuple(
            issue.message for issue in state.issues if issue.severity == IssueSeverity.WARNING
        ),
        errors=(
            error_message,
            *(issue.message for issue in state.issues if issue.severity == IssueSeverity.ERROR),
        ),
        generated_at=failed_at,
    )
    object_prefix = f"runs/{state.case.case_id}/reports/{state.run_id}"
    try:
        object_store = build_object_store(runtime.settings)
        await write_report_bundle(
            report=report.model_dump(mode="json"),
            output_dir=runtime.settings.report_output_dir / state.run_id,
            stem="report",
            title=f"CRT Agent 失败报告 {state.run_id}",
            metadata={
                "run_id": state.run_id,
                "case_id": state.case.case_id,
                "report_type": report.report_type,
                "report_authority": report.authority,
                "failed_at": failed_at.isoformat(),
            },
            sections=(
                ReportSection(title="运行失败", items=(error_message,)),
                ReportSection(
                    title="最后完成节点",
                    items=(state.control.last_completed_node or "none",),
                ),
            ),
            object_store=object_store,
            object_prefix=object_prefix,
        )
        with runtime.database.session() as session:
            AgentReportRepository(session).index(
                report,
                run_id=state.run_id,
                json_ref=f"{object_prefix}/report.json",
                markdown_ref=f"{object_prefix}/report.md",
            )
        return report_id
    except Exception:
        return None
