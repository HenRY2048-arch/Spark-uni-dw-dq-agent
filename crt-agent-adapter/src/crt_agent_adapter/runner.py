"""Execute external warehouse cases through the unchanged CRT Agent graph."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, date, datetime

from crt_agent.analysis import (
    ClaimGenerator,
    CubeProbeQueryGenerator,
    CubeProbeSampleMatcher,
    SkillRegistry,
)
from crt_agent.config import AppSettings
from crt_agent.contracts.models import AgentCase
from crt_agent.llm.factory import build_llm_from_settings
from crt_agent.persistence import Database, build_database
from crt_agent.persistence.agent_repository import AgentRunRepository
from crt_agent.workflow import (
    AgentNodes,
    CrtAgentState,
    async_postgres_checkpointer_with_migrations,
    build_agent_graph,
)
from langchain_core.runnables import RunnableConfig
from langgraph.types import Command

from .assembly import build_adapter_evidence
from .compiler import CompiledProfile, compile_profile
from .loader import ProfileLoader


async def run_external_case(
    *,
    profile_path: str,
    settings: AppSettings,
    run_id: str,
    gate_run_id: str,
    target_dt: date,
    pipeline_run_id: str | None = None,
    airflow_dag_id: str | None = None,
    airflow_run_id: str | None = None,
    spark_application_ids: tuple[str, ...] = (),
    generator_manifest_path: str | None = None,
    include_airflow_task_logs: bool = False,
    requested_by: str = "crt-adapter",
) -> CrtAgentState:
    loaded = ProfileLoader.load(profile_path)
    compiled = compile_profile(loaded)
    case = AgentCase(
        trigger_type="external_gate_run",
        target_dt=target_dt,
        gate_run_id=gate_run_id,
        pipeline_run_id=pipeline_run_id or gate_run_id,
        airflow_dag_id=airflow_dag_id,
        airflow_run_id=airflow_run_id,
        spark_application_ids=spark_application_ids,
        generator_manifest_path=generator_manifest_path,
        include_airflow_task_logs=include_airflow_task_logs,
        requested_by=requested_by,
    )
    return await _invoke(
        compiled=compiled,
        settings=settings,
        run_id=run_id,
        case=case,
    )


async def resume_external_case(
    *,
    profile_path: str,
    settings: AppSettings,
    run_id: str,
    probe_decision: str | None = None,
    reason: str = "",
) -> CrtAgentState:
    loaded = ProfileLoader.load(profile_path)
    compiled = compile_profile(loaded)
    database = build_database(settings)
    try:
        with database.session() as session:
            run = AgentRunRepository(session).get(run_id)
    finally:
        database.dispose()
    if run is None:
        raise ValueError(f"Unknown adapter run: {run_id}")
    if run.status in {"completed", "cancelled"}:
        raise ValueError(f"Adapter run {run_id} is already terminal: {run.status}")
    return await _invoke(
        compiled=compiled,
        settings=settings,
        run_id=run_id,
        case=None,
        resume=True,
        probe_decision=probe_decision,
        reason=reason,
    )


async def _invoke(
    *,
    compiled: CompiledProfile,
    settings: AppSettings,
    run_id: str,
    case: AgentCase | None,
    resume: bool = False,
    probe_decision: str | None = None,
    reason: str = "",
) -> CrtAgentState:
    config: RunnableConfig = {"configurable": {"thread_id": run_id}}
    assembly = build_adapter_evidence(compiled, settings=settings)
    try:
        evidence_runtime = assembly.runtime
        skills_dir = compiled.loaded.skills_dir or evidence_runtime.settings.skills_dir
        skill_registry = SkillRegistry.discover(skills_dir)
        llm = build_llm_from_settings(evidence_runtime.settings)
        claim_generator = (
            ClaimGenerator(llm, max_attempts=evidence_runtime.settings.llm_max_attempts)
            if llm is not None
            else None
        )
        cube_query_generator = (
            CubeProbeQueryGenerator(llm, max_attempts=evidence_runtime.settings.llm_max_attempts)
            if llm is not None
            else None
        )
        cube_sample_matcher = (
            CubeProbeSampleMatcher(llm, max_attempts=evidence_runtime.settings.llm_max_attempts)
            if llm is not None
            else None
        )
        probe_binding = assembly.probe_binding
        nodes = AgentNodes(
            evidence_runtime=evidence_runtime,
            evidence_store=assembly.evidence_store,
            database=assembly.database,
            skill_registry=skill_registry,
            claim_generator=claim_generator,
            object_store=assembly.object_store,
            cube_client=probe_binding.client if probe_binding is not None else None,
            cube_capabilities=(probe_binding.capabilities if probe_binding is not None else ()),
            cube_query_generator=cube_query_generator,
            cube_sample_matcher=cube_sample_matcher,
        )
        async with async_postgres_checkpointer_with_migrations(
            evidence_runtime.settings
        ) as checkpointer:
            graph = build_agent_graph(nodes=nodes, checkpointer=checkpointer)
            if case is not None:
                _ensure_run_absent(assembly.database, run_id)
                result = await graph.ainvoke(
                    CrtAgentState.initial(run_id=run_id, case=case),
                    config=config,
                )
            else:
                snapshot = await graph.aget_state(config)
                if snapshot is None or not snapshot.next:
                    raise ValueError(f"Adapter run {run_id} has no resumable checkpoint")
                payload = _resume_payload(snapshot.tasks, probe_decision, reason)
                result = await graph.ainvoke(Command(resume=payload), config=config)
        state, interrupted = _coerce_state(result)
        if interrupted:
            _record_interrupt(assembly.database, state)
        return state
    finally:
        await assembly.runtime.close()


def _ensure_run_absent(database: Database, run_id: str) -> None:
    with database.session() as session:
        if AgentRunRepository(session).get(run_id) is not None:
            raise ValueError(f"Adapter run already exists: {run_id}")


def _coerce_state(result: object) -> tuple[CrtAgentState, bool]:
    if isinstance(result, CrtAgentState):
        return result, False
    if not isinstance(result, Mapping):
        raise TypeError(f"Unexpected graph result: {type(result).__name__}")
    payload = dict(result)
    interrupts = payload.pop("__interrupt__", None)
    return CrtAgentState.model_validate(payload), bool(interrupts)


def _record_interrupt(database: Database, state: CrtAgentState) -> None:
    now = datetime.now(UTC)
    node = state.control.current_node or state.control.last_completed_node or "runtime"
    state.control.status = "paused"
    state.control.current_node = node
    state.control.terminal_reason = "graph interrupt"
    state.control.finished_at = None
    state.updated_at = now
    with database.session() as session:
        AgentRunRepository(session).update(run_id=state.run_id, status="paused", current_node=node)


def _resume_payload(
    tasks: object,
    probe_decision: str | None,
    reason: str,
) -> dict[str, str]:
    task_values = tasks if isinstance(tasks, tuple) else ()
    for task in task_values:
        interrupts = getattr(task, "interrupts", ())
        for item in interrupts:
            value = getattr(item, "value", None)
            if isinstance(value, dict) and value.get("action") == "cube_probe_approval":
                action = probe_decision or "reject"
                if action not in {"approve", "reject", "regenerate"}:
                    raise ValueError("--probe-decision must be approve, reject, or regenerate")
                return {"action": action, "reason": reason}
    return {"action": "resume", "reason": reason}
