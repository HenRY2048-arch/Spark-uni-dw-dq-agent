"""从归一化证据构建确定性事实。

EvidenceBundle，并将返回的 FactSheet 写入 ``CrtAgentState``。
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, TypeVar

from crt_agent.contracts.models import AgentCase, Fact, FactSheet
from crt_agent.evidence.models import EvidenceBundle, EvidenceItem, EvidenceType

from .semantic import SemanticContextBuildResult

GATE_RUN_INTEGRITY_FACT = "gate_run_integrity"
GATE_STATUS_FACT = "gate_status"
GATE_METRIC_VALUE_FACT = "gate_metric_value"
SEMANTIC_GAP_FACT = "semantic_gap"
AIRFLOW_RUN_STATUS_FACT = "airflow_run_status"
AIRFLOW_TASK_STATUS_FACT = "airflow_task_status"
SPARK_APPLICATION_STATUS_FACT = "spark_application_status"
SPARK_JOB_STATUS_FACT = "spark_job_status"
SPARK_STAGE_STATUS_FACT = "spark_stage_status"
GENERATOR_RUN_STATUS_FACT = "generator_run_status"
LINEAGE_PLANNED_FACT = "lineage_planned"
LINEAGE_PRODUCER_STATUS_FACT = "lineage_producer_status"
LINEAGE_OBSERVED_EVENT_FACT = "lineage_observed_event"
LINEAGE_UNKNOWN_DATASET_FACT = "lineage_unknown_dataset"
EVIDENCE_CONFLICT_FACT = "evidence_conflict"

_T = TypeVar("_T")


def build_fact_sheet(
    case: AgentCase,
    bundle: EvidenceBundle,
    semantic: SemanticContextBuildResult,
) -> FactSheet:
    """构建供后续决策节点使用的确定性事实视图。

    当前实现前段覆盖 Gate 证据轴。Runtime 和 Lineage 事实、跨来源冲突以及
    额外缺失证据规则需要在同一 FactSheet 上继续扩展后，本函数才算完整。
    """

    if case.case_id != bundle.case_id:
        raise ValueError(
            f"Case 与 EvidenceBundle 不一致：case_id={case.case_id!r}, "
            f"bundle.case_id={bundle.case_id!r}"
        )

    if not semantic.complete:
        return _build_semantic_gap_sheet(bundle, semantic)

    gate_facts = build_gate_facts(bundle)
    runtime_facts = build_runtime_facts(bundle)
    lineage_facts = build_lineage_facts(bundle)
    facts = (*gate_facts, *runtime_facts, *lineage_facts)
    conflicts = build_fact_conflicts(bundle, facts)

    return FactSheet(
        confirmed_facts=facts,
        conflicts=conflicts,
        missing_evidence=build_missing_evidence(case, bundle),
        evidence_refs=_fact_evidence_refs((*facts, *conflicts)),
    )


def build_gate_facts(bundle: EvidenceBundle) -> tuple[Fact, ...]:
    """将 Gate 证据转换为事实，不解释根因。"""

    gate_items = sorted(
        bundle.items_of_type(EvidenceType.GATE),
        key=lambda item: (
            {"run": 0, "finding": 1}.get(item.subtype, 2),
            item.source_key,
            item.evidence_id,
        ),
    )

    facts: list[Fact] = []
    for item in gate_items:
        if item.subtype == "run":
            run_fact = _gate_run_fact(item)
            if run_fact is not None:
                facts.append(run_fact)
            continue

        if item.subtype == "finding":
            facts.extend(_gate_finding_facts(item))

    return tuple(facts)


def _gate_run_fact(item: EvidenceItem) -> Fact | None:
    integrity = item.payload.get("integrity")
    if not isinstance(integrity, dict):
        return None

    status = _text(integrity.get("status"))
    if status is None:
        return None

    reasons = _text_list(integrity.get("reasons"))
    limitations = _text_list(item.payload.get("limitations"))
    payload = {
        "integrity": dict(integrity),
        "limitations": list(limitations),
    }
    return Fact(
        fact_type=GATE_RUN_INTEGRITY_FACT,
        statement=f"Gate run 证据完整性为 {status}",
        evidence_refs=(item.evidence_id,),
        dt=item.scope.dt,
        dataset_ids=item.scope.dataset_ids,
        payload={
            **payload,
            "reasons": list(reasons),
            "source_system": item.source_system,
            "source_key": item.source_key,
        },
    )


def _gate_finding_facts(item: EvidenceItem) -> tuple[Fact, ...]:
    gate_id = _text(item.payload.get("gate_id"))
    status = _text(item.payload.get("status"))
    action = _text(item.payload.get("action"))
    if gate_id is None or status is None or action is None:
        return ()

    dataset_ids = _gate_dataset_ids(item)
    facts = [
        Fact(
            fact_type=GATE_STATUS_FACT,
            statement=f"Gate {gate_id} 状态为 {status}，处置为 {action}",
            evidence_refs=(item.evidence_id,),
            dt=_text(item.payload.get("dt")) or item.scope.dt,
            gate_ids=(gate_id,),
            dataset_ids=dataset_ids,
            payload={
                "gate_class": _text(item.payload.get("gate_class")),
                "level": item.payload.get("level"),
                "status": status,
                "action": action,
                "table": _text(item.payload.get("table")),
                "detail": _text(item.payload.get("detail")),
                "policy_version": _text(item.payload.get("policy_version")),
            },
        )
    ]

    metric_value = _number(item.payload.get("metric_value"))
    threshold = _text(item.payload.get("threshold"))
    if metric_value is not None and threshold is not None:
        facts.append(
            Fact(
                fact_type=GATE_METRIC_VALUE_FACT,
                statement=f"Gate {gate_id} metric_value={metric_value:g}，threshold={threshold}",
                evidence_refs=(item.evidence_id,),
                dt=_text(item.payload.get("dt")) or item.scope.dt,
                gate_ids=(gate_id,),
                dataset_ids=dataset_ids,
                payload={
                    "metric_value": metric_value,
                    "threshold": threshold,
                    "detail": _text(item.payload.get("detail")),
                },
            )
        )

    return tuple(facts)


def _build_semantic_gap_sheet(
    bundle: EvidenceBundle,
    semantic: SemanticContextBuildResult,
) -> FactSheet:
    gate_refs: dict[str, list[EvidenceItem]] = {}
    for item in bundle.items_of_type(EvidenceType.GATE):
        if item.subtype != "finding":
            continue
        gate_id = _text(item.payload.get("gate_id"))
        if gate_id is not None:
            gate_refs.setdefault(gate_id, []).append(item)

    facts: list[Fact] = []
    missing: list[str] = list(semantic.issues)
    for missing_gate in semantic.missing_gate_semantics:
        related_items = gate_refs.get(missing_gate.gate_id, [])
        message = (
            f"Gate {missing_gate.gate_id}@{missing_gate.gate_version} 缺少可解析语义："
            f"{missing_gate.reason}"
        )
        if not related_items:
            missing.append(message)
            continue

        evidence_refs = _ordered_unique(item.evidence_id for item in related_items)
        dataset_ids = _ordered_unique(
            dataset_id for item in related_items for dataset_id in _gate_dataset_ids(item)
        )
        facts.append(
            Fact(
                fact_type=SEMANTIC_GAP_FACT,
                statement=f"{message}；不生成业务事实或候选解释。",
                evidence_refs=evidence_refs,
                dt=related_items[0].scope.dt,
                gate_ids=(missing_gate.gate_id,),
                dataset_ids=dataset_ids,
                payload={
                    "gate_version": missing_gate.gate_version,
                    "reason": missing_gate.reason,
                },
            )
        )

    confirmed_facts = tuple(facts)
    return FactSheet(
        confirmed_facts=confirmed_facts,
        missing_evidence=tuple(dict.fromkeys(missing)),
        evidence_refs=_fact_evidence_refs(confirmed_facts),
    )


def _gate_dataset_ids(item: EvidenceItem) -> tuple[str, ...]:
    primary = _text(item.payload.get("primary_dataset_id"))
    affected = _text_list(item.payload.get("affected_dataset_ids"))
    payload_ids = tuple(dataset_id for dataset_id in (primary, *affected) if dataset_id)
    return _ordered_unique((*item.scope.dataset_ids, *payload_ids))


def _fact_evidence_refs(facts: Iterable[Fact]) -> tuple[str, ...]:
    return _ordered_unique(evidence_ref for fact in facts for evidence_ref in fact.evidence_refs)


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _text_list(value: Any) -> tuple[str, ...]:
    if not isinstance(value, list):
        return ()
    return tuple(item for item in value if isinstance(item, str) and item.strip())


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _ordered_unique(values: Iterable[_T]) -> tuple[_T, ...]:
    return tuple(dict.fromkeys(values))


def build_runtime_facts(bundle: EvidenceBundle) -> tuple[Fact, ...]:
    """构建组件运行时证据。"""
    facts: list[Fact] = []
    runtime_items = sorted(
        bundle.items_of_type(EvidenceType.RUNTIME),
        key=lambda item: (item.subtype, item.source_key, item.evidence_id),
    )
    for i in runtime_items:
        if i.subtype == "spark_application":
            application = i.payload.get("application")
            jobs = i.payload.get("jobs")
            stages = i.payload.get("stages")
            if not isinstance(application, dict):
                continue
            if not isinstance(jobs, list):
                continue
            if not isinstance(stages, list):
                continue

            spk_attempts = application.get("attempts")
            if not isinstance(spk_attempts, list):
                continue
            attempt_records = [attempt for attempt in spk_attempts if isinstance(attempt, dict)]
            latest_attempt = attempt_records[-1] if attempt_records else None
            completed = latest_attempt.get("completed") if latest_attempt is not None else None
            spk_status = (
                "completed"
                if completed is True
                else "incomplete"
                if completed is False
                else "unknown"
            )
            application_id = _text(application.get("id"))
            if application_id is None and i.scope.component_ids:
                application_id = i.scope.component_ids[0]
            spk_name = _text(application.get("name"))
            component_ids = (
                (application_id,) if application_id is not None else i.scope.component_ids
            )
            display_name = spk_name or application_id or "unknown"
            item_facts = [
                Fact(
                    fact_type=SPARK_APPLICATION_STATUS_FACT,
                    statement=f"Spark 应用 {display_name} 状态为 {spk_status}",
                    evidence_refs=(i.evidence_id,),
                    dt=i.scope.dt,
                    component_ids=component_ids,
                    payload={
                        "application_id": application_id,
                        "application_name": spk_name,
                        "state": spk_status,
                        "attempt_count": len(attempt_records),
                        "attempts": [
                            {
                                "attempt_id": _text(attempt.get("attemptId")),
                                "start_time": _text(attempt.get("startTime")),
                                "end_time": _text(attempt.get("endTime")),
                                "last_updated": _text(attempt.get("lastUpdated")),
                                "duration": _number(attempt.get("duration")),
                                "spark_user": _text(attempt.get("sparkUser")),
                                "completed": attempt.get("completed"),
                                "spark_version": _text(attempt.get("appSparkVersion")),
                            }
                            for attempt in attempt_records
                        ],
                        "job_count": len(jobs),
                        "stage_count": len(stages),
                        "source_system": i.source_system,
                        "source_key": i.source_key,
                    },
                )
            ]

            for job in jobs:
                if not isinstance(job, dict):
                    continue
                job_id = job.get("jobId")
                job_name = _text(job.get("name"))
                job_status = _text(job.get("status")) or "unknown"
                display_job = job_name or (str(job_id) if job_id is not None else "unknown")
                item_facts.append(
                    Fact(
                        fact_type=SPARK_JOB_STATUS_FACT,
                        statement=f"Spark 作业 {display_job} 状态为 {job_status}",
                        evidence_refs=(i.evidence_id,),
                        dt=i.scope.dt,
                        component_ids=component_ids,
                        payload={
                            "application_id": application_id,
                            "job_id": job_id,
                            "job_name": job_name,
                            "state": job_status,
                            "submission_time": _text(job.get("submissionTime")),
                            "completion_time": _text(job.get("completionTime")),
                            "stage_ids": job.get("stageIds"),
                            "task_count": _number(job.get("numTasks")),
                            "active_task_count": _number(job.get("numActiveTasks")),
                            "completed_task_count": _number(job.get("numCompletedTasks")),
                            "failed_task_count": _number(job.get("numFailedTasks")),
                            "killed_task_count": _number(job.get("numKilledTasks")),
                            "raw_refs": list(i.raw_refs),
                        },
                    )
                )

            for stage in stages:
                if not isinstance(stage, dict):
                    continue
                stage_id = stage.get("stageId")
                stage_attempt = stage.get("attemptId")
                stage_name = _text(stage.get("name"))
                stage_status = _text(stage.get("status")) or "unknown"
                stage_identity = "/".join(
                    str(value) for value in (stage_id, stage_attempt) if value is not None
                )
                display_stage = stage_name or stage_identity or "unknown"
                item_facts.append(
                    Fact(
                        fact_type=SPARK_STAGE_STATUS_FACT,
                        statement=f"Spark 阶段 {display_stage} 状态为 {stage_status}",
                        evidence_refs=(i.evidence_id,),
                        dt=i.scope.dt,
                        component_ids=component_ids,
                        payload={
                            "application_id": application_id,
                            "stage_id": stage_id,
                            "attempt_id": stage_attempt,
                            "stage_name": stage_name,
                            "state": stage_status,
                            "submission_time": _text(stage.get("submissionTime")),
                            "completion_time": _text(stage.get("completionTime")),
                            "failure_reason": _text(stage.get("failureReason")),
                            "task_count": _number(stage.get("numTasks")),
                            "active_task_count": _number(stage.get("numActiveTasks")),
                            "completed_task_count": _number(stage.get("numCompleteTasks")),
                            "failed_task_count": _number(stage.get("numFailedTasks")),
                            "killed_task_count": _number(stage.get("numKilledTasks")),
                            "raw_refs": list(i.raw_refs),
                        },
                    )
                )

            facts.extend(item_facts)
            continue

        if i.subtype == "generator_run":
            payload = i.payload
            run_id = _text(payload.get("run_id"))
            if run_id is None:
                run_id = _text(i.scope.run_ids.get("generator"))
            stop_reason = _text(payload.get("stop_reason")) or "unknown"
            facts.extend(
                [
                    Fact(
                        fact_type=GENERATOR_RUN_STATUS_FACT,
                        statement=(f"Generator {run_id or 'unknown'} 停止原因为 {stop_reason}"),
                        evidence_refs=(i.evidence_id,),
                        dt=i.scope.dt,
                        component_ids=("crt-generator",),
                        payload={
                            "run_id": run_id,
                            "run_name": _text(payload.get("run_name")),
                            "stop_reason": stop_reason,
                            "started_at": _text(payload.get("started_at")),
                            "ended_at": _text(payload.get("ended_at")),
                            "generated_events": _number(payload.get("generated_events")),
                            "generated_truths": _number(payload.get("generated_truths")),
                            "sim_elapsed_seconds": _number(payload.get("sim_elapsed_seconds")),
                            "load_tier": _text(payload.get("load_tier")),
                            "distribution_strategy": _text(payload.get("distribution_strategy")),
                            "injections": payload.get("injections"),
                            "raw_refs": list(i.raw_refs),
                        },
                    )
                ]
            )
            continue

        if i.subtype != "airflow_run":
            continue
        dag_run = i.payload.get("dag_run")
        tasks = i.payload.get("task_instances")
        task_logs = i.payload.get("task_logs")
        if not isinstance(dag_run, dict):
            continue
        if not isinstance(tasks, list):
            continue
        if not isinstance(task_logs, dict):
            continue

        status = _text(dag_run.get("state"))
        if status is None:
            continue

        dag_id = _text(dag_run.get("dag_id"))
        run_id = _text(dag_run.get("dag_run_id"))
        identity = "/".join(value for value in (dag_id, run_id) if value is not None)
        statement_for_airflow_status = (
            f"Airflow {identity} 运行状态为 {status}"
            if identity
            else f"Airflow 运行状态为 {status}"
        )
        component_ids = (dag_id,) if dag_id is not None else i.scope.component_ids
        item_facts = [
            Fact(
                fact_type=AIRFLOW_RUN_STATUS_FACT,
                statement=statement_for_airflow_status,
                evidence_refs=(i.evidence_id,),
                dt=i.scope.dt,
                component_ids=component_ids,
                payload={
                    "dag_id": dag_id,
                    "dag_run_id": run_id,
                    "state": status,
                    "start_date": _text(dag_run.get("start_date")),
                    "end_date": _text(dag_run.get("end_date")),
                    "source_system": i.source_system,
                    "source_key": i.source_key,
                },
            )
        ]

        for task in tasks:
            if not isinstance(task, dict):
                continue
            task_id = _text(task.get("task_id"))
            task_state = _text(task.get("state"))
            if task_id is None or task_state is None:
                continue

            try_number = _number(task.get("try_number"))
            task_log = task_logs.get(task_id)
            has_task_log = isinstance(task_log, str) and bool(task_log.strip())
            attempt_text = f"，第 {int(try_number)} 次尝试" if try_number is not None else ""
            item_facts.append(
                Fact(
                    fact_type=AIRFLOW_TASK_STATUS_FACT,
                    statement=f"Airflow 任务 {task_id} 状态为 {task_state}{attempt_text}",
                    evidence_refs=(i.evidence_id,),
                    dt=i.scope.dt,
                    component_ids=component_ids,
                    payload={
                        "dag_id": dag_id,
                        "dag_run_id": run_id,
                        "task_id": task_id,
                        "state": task_state,
                        "try_number": try_number,
                        "start_date": _text(task.get("start_date")),
                        "end_date": _text(task.get("end_date")),
                        "has_task_log": has_task_log,
                        "raw_refs": list(i.raw_refs),
                    },
                )
            )
        facts.extend(item_facts)

    return tuple(facts)


def build_lineage_facts(bundle: EvidenceBundle) -> tuple[Fact, ...]:
    """将计划血缘和 OpenLineage 运行事件转换为事实。"""

    facts: list[Fact] = []
    planned_datasets: set[str] = set()
    observed_refs_by_dataset: dict[str, list[str]] = {}
    lineage_items = sorted(
        bundle.items_of_type(EvidenceType.LINEAGE),
        key=lambda item: (item.subtype, item.source_key, item.evidence_id),
    )

    for item in lineage_items:
        if item.subtype == "planned":
            datasets = item.payload.get("datasets")
            edges = item.payload.get("edges")
            gate_tables = item.payload.get("gate_tables")
            if not isinstance(datasets, dict):
                continue
            if not isinstance(edges, dict):
                continue
            if not isinstance(gate_tables, dict):
                continue
            planned_datasets.update(str(dataset_id) for dataset_id in datasets)
            facts.append(
                Fact(
                    fact_type=LINEAGE_PLANNED_FACT,
                    statement=(
                        f"计划血缘包含 {len(datasets)} 个 Dataset、"
                        f"{sum(len(values) for values in edges.values() if isinstance(values, list))} 条依赖"
                    ),
                    evidence_refs=(item.evidence_id,),
                    dt=item.scope.dt,
                    dataset_ids=tuple(sorted(planned_datasets)),
                    payload={
                        "dataset_count": len(datasets),
                        "edge_count": sum(
                            len(values) for values in edges.values() if isinstance(values, list)
                        ),
                        "gate_count": len(gate_tables),
                        "schema_version": _text(item.payload.get("schema_version")),
                        "lineage_type": _text(item.payload.get("lineage_type")),
                    },
                )
            )
            continue

        if item.subtype == "producer_status":
            state = _text(item.payload.get("state"))
            component = _text(item.payload.get("component"))
            if state is None or component is None:
                continue
            facts.append(
                Fact(
                    fact_type=LINEAGE_PRODUCER_STATUS_FACT,
                    statement=f"OpenLineage 生产端 {component} 状态为 {state}",
                    evidence_refs=(item.evidence_id,),
                    dt=item.scope.dt,
                    component_ids=(component,),
                    payload={
                        "pipeline_run_id": _text(item.payload.get("pipeline_run_id")),
                        "component": component,
                        "state": state,
                        "long_running": item.payload.get("long_running"),
                        "spark_application_id": _text(item.payload.get("spark_application_id")),
                    },
                )
            )
            continue

        if item.subtype.startswith("openlineage_"):
            event = item.payload.get("openlineage_event")
            if not isinstance(event, dict):
                continue
            job = event.get("job")
            run = event.get("run")
            if not isinstance(job, dict):
                job = {}
            if not isinstance(run, dict):
                run = {}
            input_ids = _text_list(item.payload.get("canonical_input_dataset_ids"))
            output_ids = _text_list(item.payload.get("canonical_output_dataset_ids"))
            dataset_ids = _ordered_unique((*input_ids, *output_ids))
            for dataset_id in dataset_ids:
                observed_refs_by_dataset.setdefault(dataset_id, []).append(item.evidence_id)
            event_type = _text(event.get("eventType")) or item.subtype.removeprefix("openlineage_")
            job_name = _text(job.get("name")) or "unknown"
            facts.append(
                Fact(
                    fact_type=LINEAGE_OBSERVED_EVENT_FACT,
                    statement=(
                        f"OpenLineage {event_type} {job_name}，"
                        f"输入 {len(input_ids)} 个 Dataset，输出 {len(output_ids)} 个 Dataset"
                    ),
                    evidence_refs=(item.evidence_id,),
                    dt=item.scope.dt,
                    dataset_ids=dataset_ids,
                    component_ids=item.scope.component_ids,
                    payload={
                        "event_type": event_type,
                        "event_time": _text(event.get("eventTime")),
                        "job_namespace": _text(job.get("namespace")),
                        "job_name": job_name,
                        "run_id": _text(run.get("runId")),
                        "input_dataset_ids": list(input_ids),
                        "output_dataset_ids": list(output_ids),
                    },
                )
            )

    if planned_datasets:
        for dataset_id, evidence_refs in sorted(observed_refs_by_dataset.items()):
            if dataset_id in planned_datasets:
                continue
            facts.append(
                Fact(
                    fact_type=LINEAGE_UNKNOWN_DATASET_FACT,
                    statement=f"实际血缘出现计划目录未声明的 Dataset {dataset_id}",
                    evidence_refs=tuple(dict.fromkeys(evidence_refs)),
                    dataset_ids=(dataset_id,),
                    payload={
                        "dataset_id": dataset_id,
                        "reason": "unresolved_or_unplanned_dataset",
                    },
                )
            )

    return tuple(facts)


def build_fact_conflicts(
    bundle: EvidenceBundle,
    facts: tuple[Fact, ...],
) -> tuple[Fact, ...]:
    """识别证据读取问题和同一 Gate 的互相冲突结论。"""

    conflicts: list[Fact] = []
    fact_ids_by_evidence: dict[str, list[str]] = {}
    for fact in facts:
        for evidence_ref in fact.evidence_refs:
            fact_ids_by_evidence.setdefault(evidence_ref, []).append(fact.fact_id)

    for item in bundle.items:
        for issue in item.issues:
            if issue.severity != "error":
                continue
            conflicts.append(
                Fact(
                    fact_type=EVIDENCE_CONFLICT_FACT,
                    statement=f"证据冲突 [{issue.code}]：{issue.message}",
                    evidence_refs=(item.evidence_id,),
                    related_fact_ids=tuple(fact_ids_by_evidence.get(item.evidence_id, [])),
                    payload=issue.model_dump(mode="json"),
                )
            )

    gate_facts: dict[str, list[Fact]] = {}
    for fact in facts:
        if fact.fact_type != GATE_STATUS_FACT:
            continue
        for gate_id in fact.gate_ids:
            gate_facts.setdefault(gate_id, []).append(fact)
    for gate_id, grouped in sorted(gate_facts.items()):
        conclusions = {
            (
                _text(fact.payload.get("status")),
                _text(fact.payload.get("action")),
            )
            for fact in grouped
        }
        if len(conclusions) <= 1:
            continue
        conflicts.append(
            Fact(
                fact_type=EVIDENCE_CONFLICT_FACT,
                statement=f"Gate {gate_id} 同时存在多个不一致的状态结论",
                evidence_refs=_fact_evidence_refs(grouped),
                related_fact_ids=tuple(fact.fact_id for fact in grouped),
                gate_ids=(gate_id,),
                payload={
                    "conclusions": [
                        {"status": status, "action": action}
                        for status, action in sorted(
                            conclusions,
                            key=lambda value: (value[0] or "", value[1] or ""),
                        )
                    ]
                },
            )
        )
    return tuple(conflicts)


def build_missing_evidence(
    case: AgentCase,
    bundle: EvidenceBundle,
) -> tuple[str, ...]:
    """汇总 Bundle 覆盖、读取问题、结构问题和期望关联缺口。"""

    missing: list[str] = []
    if bundle.status.value != "complete":
        missing.append(f"EvidenceBundle 状态为 {bundle.status.value}")

    for coverage in bundle.coverage:
        if coverage.required and coverage.status.value != "complete":
            reason = f"：{coverage.reason}" if coverage.reason else ""
            missing.append(
                f"必需来源 {coverage.source_name} 状态为 {coverage.status.value}{reason}"
            )

    for issue in bundle.issues:
        if issue.severity == "error":
            missing.append(f"证据采集错误 [{issue.code}]：{issue.message}")
    for item in bundle.items:
        for issue in item.issues:
            if issue.severity == "error":
                missing.append(f"证据问题 [{issue.code}]：{issue.message}")

    runtime_items = bundle.items_of_type(EvidenceType.RUNTIME)
    has_airflow_evidence = any(item.subtype == "airflow_run" for item in runtime_items)
    airflow_dag_id = _text(case.airflow_dag_id)
    airflow_run_id = _text(case.airflow_run_id)
    if (airflow_dag_id is not None or airflow_run_id is not None) and not has_airflow_evidence:
        missing.append("Case 关联了 Airflow 运行，但 EvidenceBundle 中没有 airflow_run 证据")

    for item in runtime_items:
        if item.subtype == "airflow_run":
            if not isinstance(item.payload.get("dag_run"), dict):
                missing.append("Airflow 证据缺少 DAG 运行对象")
            if not isinstance(item.payload.get("task_instances"), list):
                missing.append("Airflow 证据缺少任务实例列表")
            if not isinstance(item.payload.get("task_logs"), dict):
                missing.append("Airflow 证据缺少任务日志映射")
        elif item.subtype == "spark_application":
            if not isinstance(item.payload.get("application"), dict):
                missing.append("Spark 证据缺少应用对象")
            if not isinstance(item.payload.get("jobs"), list):
                missing.append("Spark 证据缺少作业列表")
            if not isinstance(item.payload.get("stages"), list):
                missing.append("Spark 证据缺少阶段列表")

    return tuple(dict.fromkeys(missing))
