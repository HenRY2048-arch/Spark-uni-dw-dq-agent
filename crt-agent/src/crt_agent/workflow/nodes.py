from __future__ import annotations

# 工作流节点层：从 state 读取输入，调用领域组件，再把结果写回 state。
import hashlib
import json
import uuid
from datetime import UTC, datetime
from typing import Any, Literal

from langgraph.errors import GraphInterrupt
from langgraph.types import interrupt

from crt_agent.analysis.claims import ClaimGenerator
from crt_agent.analysis.cube_probe import (
    CubeProbeQueryGenerator,
    CubeProbeSampleMatcher,
)
from crt_agent.analysis.decision import SkillRouter, assess_sufficiency
from crt_agent.analysis.skill_registry import SkillRegistry
from crt_agent.catalog.semantic_repository import SemanticRepository
from crt_agent.contracts.models import AgentCase, Fact
from crt_agent.evidence.factory import EvidenceRuntime
from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceCollectionRequest,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
    IssueSeverity,
    ProbeCollectionRequest,
    QualityWindow,
)
from crt_agent.evidence.store import EvidenceStore
from crt_agent.facts.builders import build_fact_sheet as build_fact_sheet_domain
from crt_agent.facts.semantic import (
    SemanticContextBuildResult,
    build_semantic_context,
)
from crt_agent.memory import HistoryMemoryStore
from crt_agent.persistence import Database, ObjectStore
from crt_agent.persistence.agent_models import AgentCaseRecord
from crt_agent.persistence.agent_repository import (
    AgentCaseRepository,
    AgentEvidenceRepository,
    AgentReportRepository,
    AgentRunRepository,
    ProbeExecutionRepository,
)
from crt_agent.providers.probe import (
    CubeClient,
    CubeProbeCapability,
    CubeQuery,
    CubeQueryResult,
)
from crt_agent.providers.probe.models import ProbeDefinition, ProbeResult
from crt_agent.report.builder import build_agent_run_report
from crt_agent.report.writer import ReportSection, write_report_bundle
from crt_agent.validation.claims import validate_analysis_claims

from .state import (
    AnalysisState,
    CrtAgentState,
    CubeProbeState,
    EvidenceMergeRecord,
    EvidenceState,
    FactsState,
    ProbeState,
    ReportState,
    SemanticsState,
    SkillsState,
    StateIssue,
    SufficiencyState,
)


def _now() -> datetime:
    """返回带时区的当前时间，避免不同环境写入无时区时间。"""

    return datetime.now(UTC)


class AgentNodes:
    """工作流节点集合。"""

    def __init__(
        self,
        *,
        evidence_runtime: EvidenceRuntime,
        evidence_store: EvidenceStore,
        database: Database,
        skill_registry: SkillRegistry,
        claim_generator: ClaimGenerator | None,
        object_store: ObjectStore,
        probe_definitions: tuple[ProbeDefinition, ...] = (),
        cube_client: CubeClient | None = None,
        cube_capabilities: tuple[CubeProbeCapability, ...] = (),
        cube_query_generator: CubeProbeQueryGenerator | None = None,
        cube_sample_matcher: CubeProbeSampleMatcher | None = None,
        history_memory: HistoryMemoryStore | None = None,
    ) -> None:
        # 客户端和连接由外部注入，不放进会被保存到 checkpoint 的 state。
        self.evidence_runtime = evidence_runtime
        self.evidence_store = evidence_store
        self.database = database
        self.skill_registry = skill_registry
        self.claim_generator = claim_generator
        self.object_store = object_store
        self.cube_client = cube_client
        self.cube_query_generator = cube_query_generator
        self.cube_sample_matcher = cube_sample_matcher
        self.history_memory = history_memory
        # 只保存 Probe 定义，不执行检查。
        self._probe_definitions = {
            definition.probe_id: definition for definition in probe_definitions
        }
        self._cube_capabilities = {
            capability.capability_id: capability for capability in cube_capabilities
        }

    def create_case(self, state: CrtAgentState) -> CrtAgentState:
        """创建分析单和本次运行记录。"""

        if state.case is None:
            raise ValueError("缺少 AgentCase")
        with self.database.session() as session:
            case_repository = AgentCaseRepository(session)
            # 同一个 Gate 运行复用分析单，每次 Agent 执行新建运行记录。
            existing = case_repository.get_by_gate_run(state.case.gate_run_id)
            if existing is not None:
                state.case = _case_from_record(existing)
            else:
                case_repository.create(state.case)
            AgentRunRepository(session).create(
                run_id=state.run_id,
                case_id=state.case.case_id,
                status="running",
            )
        state.control.status = "running"
        return self._finish_node(state, "create_case")

    def read_run_status(self, run_id: str) -> str | None:
        """Read the service-side status used for cooperative pause/cancel."""

        with self.database.session() as session:
            run = AgentRunRepository(session).get(run_id)
        return None if run is None else run.status

    async def collect_evidence(self, state: CrtAgentState) -> CrtAgentState:
        """采集一次完整证据，并生成一个证据包。"""

        case = _require_case(state)
        collection_id = state.evidence.collection_id or _new_id("collection")
        # Case 没有 Spark 应用编号和 Generator 清单路径，不能在这里自行补值。
        request = self.evidence_runtime.build_request(
            case_id=case.case_id,
            collection_id=collection_id,
            pipeline_run_id=case.pipeline_run_id or case.gate_run_id,
            target_dt=case.target_dt.isoformat(),
            gate_run_id=case.gate_run_id,
            airflow_dag_id=case.airflow_dag_id,
            airflow_run_id=case.airflow_run_id,
            spark_application_ids=case.spark_application_ids,
            generator_manifest_path=case.generator_manifest_path,
            focus_finding_ids=case.focus_finding_ids,
            include_airflow_task_logs=case.include_airflow_task_logs,
            stream_windows=case.stream_windows,
        )
        bundle = await self.evidence_runtime.collector.collect_full(request)
        # state 只保存证据包引用和摘要，完整证据保存在 EvidenceStore。
        state.evidence = _evidence_state(
            state,
            bundle,
            collection_id=collection_id,
            revision=state.evidence.bundle_revision + 1,
        )
        return self._finish_node(
            state,
            "collect_evidence",
            bundle_id=bundle.bundle_id,
        )

    async def prepare_semantic_context(self, state: CrtAgentState) -> CrtAgentState:
        """根据证据里的 Gate 类型和版本，找到对应的语义资料。"""

        bundle = await self._load_bundle(state)
        with self.database.session() as session:
            result = build_semantic_context(
                bundle,
                SemanticRepository(session),
            )
        # 缺语义不在这里中断，交给证据充分性判断处理。
        state.semantics = SemanticsState(
            context=result.context,
            complete=result.complete,
            built_from_bundle_revision=state.evidence.bundle_revision,
            missing_gate_semantics=result.missing_gate_semantics,
            issues=result.issues,
        )
        return self._finish_node(state, "prepare_semantic_context")

    async def build_fact_sheet(self, state: CrtAgentState) -> CrtAgentState:
        """从分析单、证据包和语义资料中生成事实清单。"""

        case = _require_case(state)
        bundle = await self._load_bundle(state)
        sheet = build_fact_sheet_domain(
            case,
            bundle,
            self._semantic_result(state),
        )
        # 版本号用于区分 Probe 前后生成的事实。
        state.facts = FactsState(
            sheet=sheet,
            revision=state.facts.revision + 1,
            source_bundle_id=bundle.bundle_id,
        )
        return self._finish_node(state, "build_fact_sheet")

    async def resolve_skills(self, state: CrtAgentState) -> CrtAgentState:
        """根据事实和证据，选择当前适用的技能。"""

        if state.facts.sheet is None:
            raise ValueError("缺少 FactSheet")
        bundle = await self._load_bundle(state)
        # 确定性匹配，不调用 LLM，也不执行技能。
        selection = SkillRouter(self.skill_registry.list()).select(
            fact_sheet=state.facts.sheet,
            bundle=bundle,
        )
        state.skills = SkillsState(
            selection=selection,
            revision=state.skills.revision + 1,
            resolved_at_fact_revision=state.facts.revision,
            resolved_at_bundle_revision=state.evidence.bundle_revision,
        )
        return self._finish_node(state, "resolve_skills")

    async def assess_sufficiency(self, state: CrtAgentState) -> CrtAgentState:
        """判断当前证据够不够，以及下一步是停止、出事实报告、做 Probe 还是分析。"""

        if state.facts.sheet is None or state.skills.selection is None:
            raise ValueError("缺少 FactSheet 或 SkillSelection")
        bundle = await self._load_bundle(state)
        result = assess_sufficiency(
            fact_sheet=state.facts.sheet,
            bundle=bundle,
            semantic=self._semantic_result(state),
            skill_selection=state.skills.selection,
            registered_probe_ids=(
                *self._probe_definitions,
                *self._cube_capabilities,
            ),
            probe_attempted=state.probes.attempted,
            probe_completed=state.probes.status == "completed",
        )
        state.sufficiency = SufficiencyState(
            result=result,
            assessment_round=state.sufficiency.assessment_round + 1,
            input_fact_revision=state.facts.revision,
            input_bundle_revision=state.evidence.bundle_revision,
        )
        return self._finish_node(state, "assess_sufficiency")

    async def run_probes(self, state: CrtAgentState) -> CrtAgentState:
        """执行一轮只读 Probe，并把新证据并入原来的证据包。"""

        case = _require_case(state)
        if state.sufficiency.result is None:
            raise ValueError("缺少 SufficiencyResult")
        candidate_ids = state.sufficiency.result.candidate_probe_ids
        if not candidate_ids:
            raise ValueError("没有候选 Probe")
        # 当前流程只允许执行一轮 Probe。
        if state.probes.attempted:
            raise ValueError("Probe 已经执行过")

        cube_candidate_ids = tuple(
            probe_id for probe_id in candidate_ids if probe_id in self._cube_capabilities
        )
        if cube_candidate_ids:
            try:
                return await self._run_cube_probe(
                    state,
                    cube_candidate_ids,
                )
            except Exception as exc:
                if isinstance(exc, GraphInterrupt):
                    raise
                state.issues += (
                    StateIssue(
                        code="CUBE_PROBE_FAILED",
                        message=f"Cube Probe 失败，已降级为事实报告：{exc}",
                        node="run_probes",
                        severity=IssueSeverity.ERROR,
                    ),
                )
                state.probes = ProbeState(
                    probe_round=1,
                    status="failed",
                    requested_probe_ids=candidate_ids,
                    failed_probe_ids=candidate_ids,
                    started_at=_now(),
                    finished_at=_now(),
                    cube=state.probes.cube,
                )
                return self._finish_node(state, "run_probes")

        # 拿到旧包
        previous_bundle = await self._load_bundle(state)
        # 组装采集请求
        probe_requests = tuple(
            ProbeCollectionRequest(
                probe_id=probe_id,
                gate_id=self._probe_gate_id(state, probe_id),
            )
            for probe_id in candidate_ids
        )
        collection_id = state.evidence.collection_id or _new_id("collection")
        request = self.evidence_runtime.build_request(
            case_id=case.case_id,
            collection_id=collection_id,
            pipeline_run_id=case.pipeline_run_id or case.gate_run_id,
            target_dt=case.target_dt.isoformat(),
            gate_run_id=case.gate_run_id,
            airflow_dag_id=case.airflow_dag_id,
            airflow_run_id=case.airflow_run_id,
            focus_finding_ids=case.focus_finding_ids,
            probe_requests=probe_requests,
        )
        # 只增量合并 Probe 证据，其他来源继续使用旧结果。
        updated_bundle = await self.evidence_runtime.collector.collect_incremental(
            request,
            previous_bundle,
            source_names=("probe",),
        )

        probe_results = [
            ProbeResult.model_validate(item.payload)
            for item in updated_bundle.items_of_type(EvidenceType.PROBE)
            if item.subtype == "query_result"
        ]
        with self.database.session() as session:
            repository = ProbeExecutionRepository(session)
            for result in probe_results:
                repository.record(result, run_id=state.run_id)

        completed_ids = tuple(result.probe_id for result in probe_results)
        failed_ids = tuple(probe_id for probe_id in candidate_ids if probe_id not in completed_ids)
        started_at = min(
            (result.started_at for result in probe_results),
            default=_now(),
        )
        finished_at = max(
            (result.completed_at for result in probe_results),
            default=_now(),
        )
        merged = _evidence_state(
            state,
            updated_bundle,
            collection_id=collection_id,
            revision=state.evidence.bundle_revision + 1,
            merge_record=EvidenceMergeRecord(
                from_bundle_id=previous_bundle.bundle_id,
                to_bundle_id=updated_bundle.bundle_id,
                source_names=("probe",),
                probe_execution_ids=tuple(result.execution_id for result in probe_results),
                evidence_delta_count=len(updated_bundle.items) - len(previous_bundle.items),
            ),
        )
        state.evidence = merged
        state.probes = ProbeState(
            probe_round=1,
            status="failed" if failed_ids else "completed",
            requested_probe_ids=candidate_ids,
            completed_probe_ids=completed_ids,
            failed_probe_ids=failed_ids,
            execution_ids=tuple(result.execution_id for result in probe_results),
            merged_bundle_id=updated_bundle.bundle_id,
            started_at=started_at,
            finished_at=finished_at,
        )
        return self._finish_node(
            state,
            "run_probes",
            bundle_id=updated_bundle.bundle_id,
        )

    def _cube_evidence(
        self,
        state: CrtAgentState,
        capability: CubeProbeCapability,
        query: CubeQuery,
        result: CubeQueryResult,
        *,
        subtype: str,
        summary: str,
        raw_ref: str | None,
    ) -> tuple[EvidenceItem, EvidenceCollectionRequest]:
        payload = {
            "capability_id": capability.capability_id,
            "query_hash": _cube_query_hash(query),
            "query": query.model_dump(mode="json"),
            "rows": result.rows,
            "annotation": result.annotation,
        }
        return self._cube_evidence_from_payload(
            state,
            capability,
            query,
            subtype=subtype,
            summary=summary,
            payload=payload,
            raw_ref=raw_ref,
        )

    def _cube_evidence_from_payload(
        self,
        state: CrtAgentState,
        capability: CubeProbeCapability,
        query: CubeQuery,
        *,
        subtype: str,
        summary: str,
        payload: dict[str, Any],
        raw_ref: str | None,
    ) -> tuple[EvidenceItem, EvidenceCollectionRequest]:
        case = _require_case(state)
        collection_id = state.evidence.collection_id or _new_id("collection")
        request = self.evidence_runtime.build_request(
            case_id=case.case_id,
            collection_id=collection_id,
            pipeline_run_id=case.pipeline_run_id or case.gate_run_id,
            target_dt=case.target_dt.isoformat(),
            gate_run_id=case.gate_run_id,
            airflow_dag_id=case.airflow_dag_id,
            airflow_run_id=case.airflow_run_id,
            spark_application_ids=case.spark_application_ids,
            generator_manifest_path=case.generator_manifest_path,
            focus_finding_ids=case.focus_finding_ids,
            include_airflow_task_logs=case.include_airflow_task_logs,
            stream_windows=case.stream_windows,
        )
        query_hash = _cube_query_hash(query)
        payload = {
            **payload,
            "capability_id": capability.capability_id,
            "query_hash": query_hash,
        }
        item = EvidenceItem.build(
            evidence_type=EvidenceType.PROBE,
            subtype=subtype,
            authority=EvidenceAuthority.PROBE_RAW,
            source_system="cube-duckdb",
            source_key=f"{capability.capability_id}:{subtype}:{query_hash}",
            summary=summary,
            payload=payload,
            scope=EvidenceScope(
                case_id=case.case_id,
                dt=case.target_dt.isoformat(),
                run_ids={"gate": case.gate_run_id},
                dataset_ids=capability.cube_names,
            ),
            raw_refs=(raw_ref,) if raw_ref else (),
            observed_at=_now(),
            contract_hash=query_hash,
        )
        return item, request

    async def _run_cube_probe(
        self,
        state: CrtAgentState,
        candidate_ids: tuple[str, ...],
    ) -> CrtAgentState:
        case = _require_case(state)
        if (
            self.cube_client is None
            or self.cube_query_generator is None
            or self.cube_sample_matcher is None
        ):
            raise ValueError("缺少 CubeClient、CubeProbeQueryGenerator 或 CubeProbeSampleMatcher")
        if state.facts.sheet is None or state.skills.selection is None:
            raise ValueError("缺少 FactSheet 或 SkillSelection")
        capability = self._cube_capabilities[candidate_ids[0]]

        if state.probes.cube is None:
            bundle = await self._load_bundle(state)
            cube_meta = await self.cube_client.meta()
            query = await self.cube_query_generator.generate(
                case=case,
                fact_sheet=state.facts.sheet,
                skill_selection=state.skills.selection,
                skills=self.skill_registry.list(),
                capability=capability,
                cube_meta=cube_meta,
            )
            final_query = query.model_copy(update={"limit": capability.max_final_rows})
            query_hash = _cube_query_hash(final_query)
            sample_query = final_query.model_copy(
                update={"limit": min(final_query.limit, capability.max_sample_rows)}
            )
            sample_ref = (
                f"runs/{case.case_id}/probes/{state.run_id}/{capability.capability_id}"
                f"/sample-{query_hash}.json"
            )
            sample = await self.cube_client.load(
                sample_query,
                object_store=self.object_store,
                raw_ref=sample_ref,
            )
            schema_match, schema_reason = _cube_sample_match(sample_query, sample)
            match_result = await self.cube_sample_matcher.assess(
                case=case,
                fact_sheet=state.facts.sheet,
                skill_selection=state.skills.selection,
                skills=self.skill_registry.list(),
                capability=capability,
                query=final_query,
                result=sample,
                schema_match=schema_match,
                schema_reason=schema_reason,
            )
            sample_evidence, sample_request = self._cube_evidence(
                state,
                capability,
                final_query,
                sample,
                subtype="cube_query_sample",
                summary=(
                    f"Cube Probe {capability.capability_id} 样本返回 "
                    f"{len(sample.rows)} 行，结构匹配={schema_match}"
                ),
                raw_ref=sample.raw_ref,
            )
            match_evidence, _ = self._cube_evidence_from_payload(
                state,
                capability,
                final_query,
                subtype="cube_query_semantic_match",
                summary=(
                    f"Cube Probe {capability.capability_id} 语义匹配={match_result.match_level}"
                ),
                payload=match_result.model_dump(mode="json"),
                raw_ref=None,
            )
            approval_ready = match_result.safe_to_request_approval and match_result.match_level in {
                "high",
                "medium",
            }
            updated_bundle = await self.evidence_runtime.collector.append_items(
                sample_request,
                bundle,
                source_name="cube_probe",
                evidence_type=EvidenceType.PROBE,
                items=(sample_evidence, match_evidence),
            )
            collection_id = state.evidence.collection_id or _new_id("collection")
            state.evidence = _evidence_state(
                state,
                updated_bundle,
                collection_id=collection_id,
                revision=state.evidence.bundle_revision + 1,
            )
            state.probes = ProbeState(
                probe_round=1,
                status="running" if approval_ready else "failed",
                requested_probe_ids=candidate_ids,
                failed_probe_ids=() if approval_ready else candidate_ids,
                merged_bundle_id=updated_bundle.bundle_id,
                started_at=_now(),
                finished_at=None if approval_ready else _now(),
                cube=CubeProbeState(
                    capability_id=capability.capability_id,
                    stage="approval_pending" if approval_ready else "failed",
                    query=final_query,
                    query_hash=query_hash,
                    sample_rows=tuple(sample.rows),
                    sample_annotation=sample.annotation,
                    sample_raw_ref=sample.raw_ref,
                    sample_match=match_result.match_level,
                    sample_match_reason=match_result.semantic_rationale,
                    sample_match_result=match_result,
                    approval_status="pending" if approval_ready else "rejected",
                    approval_reason=("" if approval_ready else "小样本语义不足，未进入人工审批"),
                ),
            )
            self._finish_node(
                state,
                "run_probes",
                bundle_id=updated_bundle.bundle_id,
            )
            if not approval_ready:
                return state

        cube_probe = state.probes.cube
        if cube_probe is None or cube_probe.query is None or cube_probe.query_hash is None:
            raise ValueError("Cube Probe 状态不完整")

        decision = interrupt(
            {
                "action": "cube_probe_approval",
                "capability_id": capability.capability_id,
                "query_hash": cube_probe.query_hash,
                "query": cube_probe.query.model_dump(mode="json"),
                "sample_rows": list(cube_probe.sample_rows),
                "sample_match": cube_probe.sample_match,
                "sample_match_reason": cube_probe.sample_match_reason,
                "sample_match_result": (
                    None
                    if cube_probe.sample_match_result is None
                    else cube_probe.sample_match_result.model_dump(mode="json")
                ),
            }
        )
        action = decision.get("action") if isinstance(decision, dict) else "reject"
        reason = (
            str(decision.get("reason") or "")
            if isinstance(decision, dict)
            else "approval response missing"
        )
        if action not in {"approve", "reject", "regenerate"}:
            action = "reject"
            reason = f"unknown approval action; {reason}".strip()

        bundle = await self._load_bundle(state)
        approval_ref = (
            f"runs/{case.case_id}/probes/{state.run_id}/{capability.capability_id}"
            f"/approval-{cube_probe.query_hash}.json"
        )
        approval_payload = {
            "capability_id": capability.capability_id,
            "query_hash": cube_probe.query_hash,
            "query": cube_probe.query.model_dump(mode="json"),
            "action": action,
            "reason": reason,
        }
        await self.object_store.put_json(approval_ref, approval_payload)
        approval_evidence, request = self._cube_evidence_from_payload(
            state,
            capability,
            cube_probe.query,
            subtype="cube_query_approval",
            summary=f"Cube Probe {capability.capability_id} 人工决策={action}",
            payload=approval_payload,
            raw_ref=approval_ref,
        )

        if action != "approve":
            updated_bundle = await self.evidence_runtime.collector.append_items(
                request,
                bundle,
                source_name="cube_probe",
                evidence_type=EvidenceType.PROBE,
                items=(approval_evidence,),
            )
            state.evidence = _evidence_state(
                state,
                updated_bundle,
                collection_id=state.evidence.collection_id or _new_id("collection"),
                revision=state.evidence.bundle_revision + 1,
            )
            state.probes = state.probes.model_copy(
                update={
                    "status": "failed",
                    "finished_at": _now(),
                    "merged_bundle_id": updated_bundle.bundle_id,
                    "cube": cube_probe.model_copy(
                        update={
                            "stage": "failed",
                            "approval_status": action,
                            "approval_reason": reason,
                        }
                    ),
                }
            )
            return self._finish_node(
                state,
                "run_probes",
                bundle_id=updated_bundle.bundle_id,
            )

        final_ref = (
            f"runs/{case.case_id}/probes/{state.run_id}/{capability.capability_id}"
            f"/result-{cube_probe.query_hash}.json"
        )
        final = await self.cube_client.load(
            cube_probe.query,
            object_store=self.object_store,
            raw_ref=final_ref,
        )
        final_evidence, request = self._cube_evidence(
            state,
            capability,
            cube_probe.query,
            final,
            subtype="cube_query_result",
            summary=(f"Cube Probe {capability.capability_id} 正式结果 返回 {len(final.rows)} 行"),
            raw_ref=final.raw_ref,
        )
        updated_bundle = await self.evidence_runtime.collector.append_items(
            request,
            bundle,
            source_name="cube_probe",
            evidence_type=EvidenceType.PROBE,
            items=(approval_evidence, final_evidence),
        )
        state.evidence = _evidence_state(
            state,
            updated_bundle,
            collection_id=state.evidence.collection_id or _new_id("collection"),
            revision=state.evidence.bundle_revision + 1,
        )
        state.probes = state.probes.model_copy(
            update={
                "status": "completed",
                "finished_at": _now(),
                "completed_probe_ids": (capability.capability_id,),
                "merged_bundle_id": updated_bundle.bundle_id,
                "cube": cube_probe.model_copy(
                    update={
                        "stage": "completed",
                        "approval_status": "approved",
                        "approval_reason": reason,
                        "final_raw_ref": final.raw_ref,
                        "final_evidence_id": final_evidence.evidence_id,
                    }
                ),
            }
        )
        return self._finish_node(
            state,
            "run_probes",
            bundle_id=updated_bundle.bundle_id,
        )

    async def run_analysis(self, state: CrtAgentState) -> CrtAgentState:
        """根据事实和证据生成候选解释，不新增事实。"""

        case = _require_case(state)
        if state.facts.sheet is None or state.skills.selection is None:
            raise ValueError("缺少 FactSheet 或 SkillSelection")
        # 未配置模型时降级为事实报告，不中断运行。
        if self.claim_generator is None:
            state.issues += (
                StateIssue(
                    code="LLM_NOT_CONFIGURED",
                    message="没有配置 LLM，降级为事实报告",
                    node="run_analysis",
                    severity=IssueSeverity.WARNING,
                ),
            )
            state.analysis = AnalysisState(
                claims=(),
                recommendations=(),
                analysis_attempt=state.analysis.analysis_attempt + 1,
                input_fact_revision=state.facts.revision,
                input_bundle_revision=state.evidence.bundle_revision,
            )
            return self._finish_node(state, "run_analysis")

        bundle = await self._load_bundle(state)
        generated = await self.claim_generator.generate(
            case=case,
            bundle=bundle,
            fact_sheet=state.facts.sheet,
            semantic=self._semantic_result(state),
            skill_selection=state.skills.selection,
            skills=self.skill_registry.list(),
            run_id=state.run_id,
        )
        state.analysis = AnalysisState(
            claims=generated.claims,
            recommendations=generated.recommendations,
            analysis_attempt=state.analysis.analysis_attempt + 1,
            input_fact_revision=state.facts.revision,
            input_bundle_revision=state.evidence.bundle_revision,
            history_case_ids=generated.history_case_ids,
        )
        return self._finish_node(state, "run_analysis")

    async def validate_analysis(self, state: CrtAgentState) -> CrtAgentState:
        """检查候选解释引用的证据和事实是否真实存在。"""

        if state.facts.sheet is None:
            raise ValueError("缺少 FactSheet")
        bundle = await self._load_bundle(state)
        # 由代码校验，不让 LLM 判断另一个 LLM 的输出。
        validation = validate_analysis_claims(
            state.analysis.claims,
            bundle=bundle,
            fact_sheet=state.facts.sheet,
            recommendations=state.analysis.recommendations,
        )
        state.analysis.validation = validation
        return self._finish_node(state, "validate_analysis")

    async def render_report(self, state: CrtAgentState) -> CrtAgentState:
        """把前面得到的事实、判断、解释和检查结果组装成报告草稿。"""

        case = _require_case(state)
        if state.facts.sheet is None or state.sufficiency.result is None:
            raise ValueError("缺少 FactSheet 或 SufficiencyResult")
        bundle = await self._load_bundle(state)
        report = build_agent_run_report(
            case=case,
            bundle=bundle,
            fact_sheet=state.facts.sheet,
            sufficiency=state.sufficiency.result,
            skill_selection=state.skills.selection,
            analysis_claims=state.analysis.claims,
            check_recommendations=state.analysis.recommendations,
            validation_result=state.analysis.validation,
            limitations=state.facts.sheet.missing_evidence,
            # 只有 error 进入报告错误，warning 留在运行问题列表。
            errors=tuple(issue.message for issue in state.issues if issue.severity == "error"),
            history_case_ids=state.analysis.history_case_ids,
        )
        state.report = ReportState(
            draft=report,
            render_count=state.report.render_count + 1,
            rendered_at=_now(),
        )
        return self._finish_node(state, "render_report")

    async def persist_result(self, state: CrtAgentState) -> CrtAgentState:
        """把报告写入文件存储和数据库，然后结束本次运行。"""

        case = _require_case(state)
        if state.report.draft is None:
            raise ValueError("缺少 Report draft")
        bundle = await self._load_bundle(state)
        object_prefix = f"runs/{case.case_id}/reports/{state.run_id}"
        await write_report_bundle(
            report=state.report.draft.model_dump(mode="json"),
            output_dir=self.evidence_runtime.settings.report_output_dir / state.run_id,
            stem="report",
            title=f"CRT Agent 报告 {state.run_id}",
            metadata={
                "run_id": state.run_id,
                "case_id": case.case_id,
                "target_dt": case.target_dt.isoformat(),
                "gate_run_id": case.gate_run_id,
                "report_type": state.report.draft.report_type,
                "report_authority": state.report.draft.authority,
                "bundle_id": bundle.bundle_id,
                "contract_hash": state.report.draft.contract_hash,
            },
            sections=_report_sections(state),
            object_store=self.object_store,
            object_prefix=object_prefix,
        )
        json_ref = f"{object_prefix}/report.json"
        markdown_ref = f"{object_prefix}/report.md"
        # 证据、报告和运行状态在同一事务中提交。
        with self.database.session() as session:
            AgentEvidenceRepository(session).index_bundle(bundle)
            AgentReportRepository(session).index(
                state.report.draft,
                run_id=state.run_id,
                json_ref=json_ref,
                markdown_ref=markdown_ref,
            )
            AgentRunRepository(session).update(
                state.run_id,
                status="completed",
                report_id=state.report.draft.report_id,
                bundle_id=bundle.bundle_id,
                finished=True,
            )
        if self.history_memory is not None:
            try:
                self.history_memory.project_report(
                    state.report.draft,
                    bundle,
                    report_json_ref=json_ref,
                    source_run_id=state.run_id,
                )
            except Exception as exc:
                state.issues += (
                    StateIssue(
                        code="HISTORY_PROJECTION_FAILED",
                        message=f"历史案例候选投影失败：{exc}",
                        node="persist_result",
                        severity=IssueSeverity.WARNING,
                    ),
                )
        finished_at = _now()
        state.report.json_ref = json_ref
        state.report.markdown_ref = markdown_ref
        state.report.object_store_saved = True
        state.report.postgres_indexed = True
        state.report.run_record_updated = True
        state.report.persisted_at = finished_at
        state.control.status = "completed"
        state.control.finished_at = finished_at
        return self._finish_node(state, "persist_result")

    async def _load_bundle(self, state: CrtAgentState) -> EvidenceBundle:
        """根据 state 里的证据包编号，读取完整证据包。"""

        bundle_id = state.evidence.current_bundle_id
        if bundle_id is None:
            raise ValueError("缺少 current_bundle_id")
        return await self.evidence_store.load(bundle_id)

    @staticmethod
    def _semantic_result(state: CrtAgentState) -> SemanticContextBuildResult:
        if state.semantics.context is None:
            raise ValueError("缺少 SemanticContext")
        return SemanticContextBuildResult(
            context=state.semantics.context,
            missing_gate_semantics=state.semantics.missing_gate_semantics,
            issues=state.semantics.issues,
        )

    def _probe_gate_id(self, state: CrtAgentState, probe_id: str) -> str | None:
        """找出 Probe 对应的 Gate；无法确定唯一 Gate 时返回空值。"""

        definition = self._probe_definitions.get(probe_id)
        if definition is not None and len(definition.allowed_gate_ids) == 1:
            return definition.allowed_gate_ids[0]
        if state.facts.sheet is not None:
            gate_ids = {
                gate_id for fact in state.facts.sheet.confirmed_facts for gate_id in fact.gate_ids
            }
            if len(gate_ids) == 1:
                return next(iter(gate_ids))
        return None

    def _finish_node(
        self,
        state: CrtAgentState,
        node: str,
        *,
        bundle_id: str | None = None,
    ) -> CrtAgentState:
        """所有节点最后都调用这里，保存当前步骤和数据库中的运行进度。"""

        if state.control.status == "pending":
            state.control.status = "running"
        state.control.current_node = node
        state.control.last_completed_node = node
        state.updated_at = _now()
        with self.database.session() as session:
            AgentRunRepository(session).update(
                state.run_id,
                status=state.control.status,
                bundle_id=bundle_id,
                current_node=node,
            )
        return state


def _case_from_record(record: AgentCaseRecord) -> AgentCase:
    return AgentCase(
        case_id=record.case_id,
        trigger_type=record.trigger_type,
        target_dt=record.target_dt,
        gate_run_id=record.gate_run_id,
        pipeline_run_id=record.pipeline_run_id,
        airflow_dag_id=record.airflow_dag_id,
        airflow_run_id=record.airflow_run_id,
        spark_application_ids=tuple(record.spark_application_ids or ()),
        generator_manifest_path=record.generator_manifest_path,
        include_airflow_task_logs=record.include_airflow_task_logs,
        stream_windows=tuple(
            QualityWindow.model_validate(window) for window in record.stream_windows or ()
        ),
        focus_finding_ids=tuple(record.focus_finding_ids or ()),
        requested_by=record.requested_by,
        created_at=record.created_at,
    )


def _evidence_state(
    state: CrtAgentState,
    bundle: EvidenceBundle,
    *,
    collection_id: str,
    revision: int,
    merge_record: EvidenceMergeRecord | None = None,
) -> EvidenceState:
    """整理需要写进 state 的证据包摘要。"""

    # 完整证据不放进 state；合并记录只追加，不覆盖旧记录。
    merge_records = state.evidence.merge_records
    if merge_record is not None:
        merge_records += (merge_record,)
    return EvidenceState(
        collection_id=collection_id,
        current_bundle_id=bundle.bundle_id,
        bundle_revision=revision,
        bundle_status=bundle.status,
        coverage={row.source_name: row.status for row in bundle.coverage},
        merge_records=merge_records,
    )


def _require_case(state: CrtAgentState) -> AgentCase:
    if state.case is None:
        raise ValueError("缺少 AgentCase")
    return state.case


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:16]}"


def _cube_query_hash(query: CubeQuery) -> str:
    material = json.dumps(
        query.model_dump(mode="json", exclude_none=True),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(material.encode()).hexdigest()


def _cube_sample_match(
    query: CubeQuery,
    result: CubeQueryResult,
) -> tuple[Literal["high", "medium", "low"], str]:
    expected = {
        *query.measures,
        *query.dimensions,
        *(item.dimension for item in query.timeDimensions),
    }
    if not result.rows:
        return "medium", "样本为空；无法从返回值验证 Schema，但空结果可能本身有诊断意义"
    actual = set(result.rows[0])
    missing = sorted(expected - actual)
    if missing:
        return "low", "样本缺少请求成员：" + ", ".join(missing)
    return "high", "样本返回字段覆盖全部请求成员"


def _report_sections(state: CrtAgentState) -> tuple[ReportSection, ...]:
    report = state.report.draft
    if report is None:
        return ()
    sheet = report.fact_sheet
    sections = [
        ReportSection(
            title="报告定位",
            items=(
                f"结果类型：{_report_type_label(report.report_type)}",
                f"使用边界：{_report_authority_label(report.authority)}",
            ),
        ),
        ReportSection(
            title="确认事实",
            items=tuple(_fact_report_line(fact) for fact in sheet.confirmed_facts),
        ),
        ReportSection(
            title="冲突",
            items=tuple(_fact_report_line(fact) for fact in sheet.conflicts),
        ),
        ReportSection(
            title="缺失证据",
            items=tuple(_humanize_limitation(item) for item in sheet.missing_evidence),
        ),
        ReportSection(
            title="关键术语",
            items=(
                "未配对消费记录：用户离开内容时，没有找到该用户在同一会话中更早进入该内容的记录。",
                "实际血缘：本次任务实际读取和写出了哪些数据。",
                "数据可信检查：判断目标日数据是否可以继续供下游使用的规则检查。",
            ),
        ),
    ]
    if report.analysis_claims:
        sections.append(
            ReportSection(
                title="候选解释",
                items=tuple(
                    f"[{_claim_kind_label(claim.kind)}] {claim.statement}"
                    for claim in report.analysis_claims
                ),
            )
        )
    if report.check_recommendations:
        sections.append(
            ReportSection(
                title="只读检查建议",
                items=tuple(
                    f"{recommendation.statement}" for recommendation in report.check_recommendations
                ),
            )
        )
    if report.history_case_ids:
        sections.append(
            ReportSection(
                title="召回历史案例",
                items=tuple(report.history_case_ids),
            )
        )
    if report.validation_result is not None:
        sections.append(
            ReportSection(
                title="一致性检查",
                items=(
                    (
                        "通过"
                        if report.validation_result.passed
                        else "未通过：" + "；".join(report.validation_result.errors)
                    ),
                ),
            )
        )
    if report.errors:
        sections.append(ReportSection(title="运行错误", items=report.errors))
    if report.limitations:
        sections.append(
            ReportSection(
                title="报告限制",
                items=tuple(_humanize_limitation(item) for item in report.limitations),
            )
        )
    return tuple(sections)


def _fact_report_line(fact: Fact) -> str:
    return fact.statement


def _report_type_label(value: str) -> str:
    return {
        "facts_only": "仅展示已确认事实",
        "analysis": "已确认事实与候选解释",
        "partial": "部分分析结果，部分候选内容未通过检查",
        "failed": "系统诊断失败",
    }.get(value, value)


def _report_authority_label(value: str) -> str:
    return {
        "facts_only": "只陈述证据可以直接支持的内容，不给出根因结论",
        "facts_and_hypotheses": "事实为确定信息，候选解释仍需人工判断",
        "system_diagnostic": "仅描述系统执行情况，不作为业务结论",
    }.get(value, value)


def _claim_kind_label(value: str) -> str:
    return {"assessment": "评估", "hypothesis": "假设"}.get(value, value)


def _humanize_limitation(value: str) -> str:
    if value == "EvidenceBundle 状态为 partial":
        return "部分证据来源未完整采集。"
    if value == "缺少必需证据类型：probe":
        return "缺少只读查询证据。"
    prefix = "必需来源 "
    if value.startswith(prefix) and " 状态为 " in value:
        source, remainder = value[len(prefix) :].split(" 状态为 ", 1)
        status = remainder.split("：", 1)[0]
        reason = remainder.split("：", 1)[1] if "：" in remainder else ""
        source_label = {"lineage": "实际血缘证据"}.get(source, source)
        if source == "lineage":
            return (
                "运行血缘证据不完整：有一个后台 Spark 会话没有正常结束。"
                "该限制只影响运行证据，不能单独解释业务数据异常。"
            )
        message = f"{source_label}未完整采集（状态：{status}）。"
        if reason:
            message += reason.replace("OpenLineage 生产端", "OpenLineage 采集端")
        return message
    return value
