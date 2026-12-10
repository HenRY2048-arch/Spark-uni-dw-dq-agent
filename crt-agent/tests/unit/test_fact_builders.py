from __future__ import annotations

from datetime import date

from crt_agent.contracts.models import AgentCase, SemanticContext
from crt_agent.evidence.models import (
    CollectionIssue,
    CollectionStatus,
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceCoverage,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
    SourceStatus,
)
from crt_agent.facts.builders import (
    AIRFLOW_RUN_STATUS_FACT,
    AIRFLOW_TASK_STATUS_FACT,
    EVIDENCE_CONFLICT_FACT,
    GATE_METRIC_VALUE_FACT,
    GATE_RUN_INTEGRITY_FACT,
    GATE_STATUS_FACT,
    GENERATOR_RUN_STATUS_FACT,
    LINEAGE_OBSERVED_EVENT_FACT,
    LINEAGE_PLANNED_FACT,
    LINEAGE_PRODUCER_STATUS_FACT,
    LINEAGE_UNKNOWN_DATASET_FACT,
    PROBE_APPROVAL_FACT,
    PROBE_DISTRIBUTION_FACT,
    PROBE_RESULT_FACT,
    PROBE_SEMANTIC_MATCH_FACT,
    SEMANTIC_GAP_FACT,
    SPARK_APPLICATION_STATUS_FACT,
    SPARK_JOB_STATUS_FACT,
    SPARK_STAGE_STATUS_FACT,
    build_fact_conflicts,
    build_fact_sheet,
    build_gate_facts,
    build_lineage_facts,
    build_missing_evidence,
    build_probe_facts,
    build_runtime_facts,
)
from crt_agent.facts.semantic import MissingGateSemantic, SemanticContextBuildResult


def test_build_gate_facts_preserves_gate_evidence_without_root_cause_claims():
    run = _gate_run()
    finding = _gate_finding()
    facts = build_gate_facts(_bundle(run, finding))

    assert [fact.fact_type for fact in facts] == [
        GATE_RUN_INTEGRITY_FACT,
        GATE_STATUS_FACT,
        GATE_METRIC_VALUE_FACT,
    ]
    status_fact = facts[1]
    metric_fact = facts[2]
    assert status_fact.gate_ids == ("IV-1-03",)
    assert status_fact.dataset_ids == ("dwd.consume",)
    assert status_fact.evidence_refs == (finding.evidence_id,)
    assert "未通过" in status_fact.statement
    assert "blocked" not in status_fact.statement
    assert "内容消费配对检查" in status_fact.statement
    assert metric_fact.payload["metric_value"] == 109.0
    assert "109" in metric_fact.statement
    assert "未找到可配对记录" in metric_fact.statement
    assert "原因" not in " ".join(fact.statement for fact in facts)


def test_build_fact_sheet_uses_only_system_facts_when_semantics_are_missing():
    finding = _gate_finding()
    semantic = SemanticContextBuildResult(
        context=SemanticContext(),
        missing_gate_semantics=(
            MissingGateSemantic(
                gate_id="IV-1-03",
                gate_version="gate-v2",
                reason="没有匹配到 active Gate 语义实例和语义类型版本",
            ),
        ),
    )

    sheet = build_fact_sheet(_case(), _bundle(finding), semantic)

    assert len(sheet.confirmed_facts) == 1
    assert sheet.confirmed_facts[0].fact_type == SEMANTIC_GAP_FACT
    assert sheet.confirmed_facts[0].evidence_refs == (finding.evidence_id,)
    assert sheet.evidence_refs == (finding.evidence_id,)
    assert "不生成业务事实" in sheet.confirmed_facts[0].statement


def test_build_runtime_facts_generates_first_airflow_status_fact():
    airflow = _airflow_run()

    facts = build_runtime_facts(_bundle(airflow))

    assert len(facts) == 3
    assert facts[0].fact_type == AIRFLOW_RUN_STATUS_FACT
    assert facts[0].statement == "Airflow crt_daily_batch/manual__2026-11-20 运行状态为 failed"
    assert facts[0].component_ids == ("crt_daily_batch",)
    assert facts[0].evidence_refs == (airflow.evidence_id,)
    assert facts[0].payload["state"] == "failed"
    assert [fact.fact_type for fact in facts[1:]] == [
        AIRFLOW_TASK_STATUS_FACT,
        AIRFLOW_TASK_STATUS_FACT,
    ]
    assert facts[1].payload["task_id"] == "gate_dr"
    assert facts[1].payload["has_task_log"] is False
    assert facts[2].payload["task_id"] == "dwd"
    assert facts[2].payload["try_number"] == 2.0
    assert facts[2].payload["has_task_log"] is True


def test_build_fact_sheet_marks_missing_airflow_evidence_when_case_expects_it():
    semantic = SemanticContextBuildResult(context=SemanticContext())

    sheet = build_fact_sheet(
        _case(airflow_dag_id="crt_daily_batch", airflow_run_id="manual__2026-11-20"),
        _bundle(),
        semantic,
    )

    assert sheet.confirmed_facts == ()
    assert sheet.missing_evidence == (
        "Case 关联了 Airflow 运行，但 EvidenceBundle 中没有 airflow_run 证据",
    )


def test_build_runtime_facts_handles_airflow_and_spark_in_one_call():
    facts = build_runtime_facts(_bundle(_airflow_run(), _spark_application()))

    assert [fact.fact_type for fact in facts] == [
        AIRFLOW_RUN_STATUS_FACT,
        AIRFLOW_TASK_STATUS_FACT,
        AIRFLOW_TASK_STATUS_FACT,
        SPARK_APPLICATION_STATUS_FACT,
        SPARK_JOB_STATUS_FACT,
        SPARK_STAGE_STATUS_FACT,
    ]
    application_fact = facts[3]
    assert application_fact.payload["application_id"] == "local-1"
    assert application_fact.payload["state"] == "completed"
    assert application_fact.payload["attempt_count"] == 1
    assert application_fact.payload["attempts"][0]["attempt_id"] == "1"
    assert facts[4].payload["job_id"] == 3
    assert facts[4].payload["state"] == "succeeded"
    assert facts[5].payload["stage_id"] == 5
    assert facts[5].payload["attempt_id"] == 0
    assert facts[5].payload["state"] == "failed"


def test_build_runtime_facts_generates_generator_fact():
    facts = build_runtime_facts(_bundle(_generator_run()))

    assert len(facts) == 1
    assert facts[0].fact_type == GENERATOR_RUN_STATUS_FACT
    assert facts[0].payload["run_id"] == "run-1"
    assert facts[0].payload["generated_events"] == 100.0
    assert facts[0].payload["generated_truths"] == 8.0


def test_build_lineage_facts_covers_plan_observed_status_and_unknown_dataset():
    facts = build_lineage_facts(_bundle(_planned_lineage(), _lineage_status(), _lineage_event()))

    fact_types = [fact.fact_type for fact in facts]
    assert LINEAGE_PLANNED_FACT in fact_types
    assert LINEAGE_PRODUCER_STATUS_FACT in fact_types
    assert LINEAGE_OBSERVED_EVENT_FACT in fact_types
    assert LINEAGE_UNKNOWN_DATASET_FACT in fact_types
    observed = next(fact for fact in facts if fact.fact_type == LINEAGE_OBSERVED_EVENT_FACT)
    assert observed.payload["input_dataset_ids"] == ["ods.events"]
    assert observed.payload["output_dataset_ids"] == ["dwd.consume", "unknown.dataset"]
    unknown = next(fact for fact in facts if fact.fact_type == LINEAGE_UNKNOWN_DATASET_FACT)
    assert unknown.dataset_ids == ("unknown.dataset",)


def test_build_probe_facts_uses_final_result_and_human_language():
    sample = _probe_item(
        subtype="cube_query_sample",
        rows=[_orphan_row("1", "10", "100")],
        source_suffix="sample",
    )
    final = _probe_item(
        subtype="cube_query_result",
        rows=[
            _orphan_row("1", "10", "100"),
            _orphan_row("2", "20", "200", leave_ts="2026-11-20T11:00:00"),
        ],
        source_suffix="final",
    )
    semantic = _probe_item(
        subtype="cube_query_semantic_match",
        payload={
            "capability_id": "cube.consume_pairing_orphans",
            "match_level": "high",
            "safe_to_request_approval": True,
        },
        source_suffix="semantic",
    )
    approval = _probe_item(
        subtype="cube_query_approval",
        payload={
            "capability_id": "cube.consume_pairing_orphans",
            "action": "approve",
            "reason": "样本满足诊断目标",
        },
        source_suffix="approval",
    )

    facts = build_probe_facts(_bundle(sample, final, semantic, approval))

    assert [fact.fact_type for fact in facts] == [
        PROBE_APPROVAL_FACT,
        PROBE_RESULT_FACT,
        PROBE_DISTRIBUTION_FACT,
        PROBE_SEMANTIC_MATCH_FACT,
    ]
    result = facts[1]
    assert "返回 2 条记录" in result.statement
    assert "2 个用户" in result.statement
    assert "没有找到更早的进入记录" in result.statement
    assert result.gate_ids == ("IV-1-03",)
    assert result.evidence_refs == (final.evidence_id,)
    assert sample.evidence_id not in result.evidence_refs
    distribution = facts[2]
    assert "分布在 2 个小时" in distribution.statement
    assert distribution.payload["hour_count"] == 2


def test_build_fact_conflicts_detects_inconsistent_gate_conclusions():
    first = _gate_finding()
    second = _gate_finding(
        status="pass",
        action="G4",
        source_suffix="second",
    )
    facts = build_gate_facts(_bundle(first, second))

    conflicts = build_fact_conflicts(_bundle(first, second), facts)

    assert len(conflicts) == 1
    assert conflicts[0].fact_type == EVIDENCE_CONFLICT_FACT
    assert conflicts[0].gate_ids == ("IV-1-03",)
    assert len(conflicts[0].related_fact_ids) == 2


def test_build_missing_evidence_uses_coverage_and_item_issues():
    issue = CollectionIssue(
        code="SPARK_PAYLOAD_INVALID",
        message="Spark 应用证据结构不完整",
        severity="error",
        source="runtime",
        evidence_type=EvidenceType.RUNTIME,
    )
    bundle = _bundle(_spark_application_with_issue(issue))
    bundle = bundle.model_copy(
        update={
            "status": CollectionStatus.PARTIAL,
            "coverage": (
                EvidenceCoverage(
                    source_name="runtime",
                    evidence_type=EvidenceType.RUNTIME,
                    required=True,
                    status=SourceStatus.PARTIAL,
                    item_count=1,
                    reason="Spark 证据不完整",
                ),
            ),
        }
    )

    missing = build_missing_evidence(_case(), bundle)

    assert "EvidenceBundle 状态为 partial" in missing
    assert "必需来源 runtime 状态为 partial：Spark 证据不完整" in missing
    assert "证据问题 [SPARK_PAYLOAD_INVALID]：Spark 应用证据结构不完整" in missing


def _gate_run() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="run",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key="gate-1:complete",
        summary="Gate run complete",
        payload={
            "integrity": {"status": "complete", "reasons": []},
            "limitations": ["RC-2-02: G3"],
        },
        scope=EvidenceScope(case_id="case-1", dt="2026-11-20"),
    )


def _probe_item(
    *,
    subtype: str,
    source_suffix: str,
    rows: list[dict[str, object]] | None = None,
    payload: dict[str, object] | None = None,
) -> EvidenceItem:
    body = {
        "capability_id": "cube.consume_pairing_orphans",
        "row_count": len(rows or []),
        **(payload or {}),
    }
    if rows is not None:
        body["rows"] = rows
    return EvidenceItem.build(
        evidence_type=EvidenceType.PROBE,
        subtype=subtype,
        authority=EvidenceAuthority.PROBE_RAW,
        source_system="cube-duckdb",
        source_key=f"probe:consume:{subtype}:{source_suffix}",
        summary=subtype,
        payload=body,
        scope=EvidenceScope(
            case_id="case-1",
            dt="2026-11-20",
            dataset_ids=("consume_pairing_orphans",),
        ),
    )


def _orphan_row(
    user: str,
    session: str,
    item: str,
    *,
    leave_ts: str = "2026-11-20T10:00:00",
) -> dict[str, object]:
    return {
        "consume_pairing_orphans.user_id": user,
        "consume_pairing_orphans.session_id": session,
        "consume_pairing_orphans.item_id": item,
        "consume_pairing_orphans.leave_ts": leave_ts,
    }


def _gate_finding(
    *,
    status: str = "blocked",
    action: str = "G0",
    source_suffix: str = "primary",
) -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="finding",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key=f"gate-1:IV-1-03:{source_suffix}",
        summary=f"IV-1-03 {status}",
        payload={
            "gate_id": "IV-1-03",
            "gate_class": "IV",
            "level": 1,
            "status": status,
            "action": action,
            "metric_value": 109.0,
            "threshold": "orphan=0 & dwd_consume=matched",
            "detail": "leave=1620 matched=1511 orphan=109 dwd_consume=1511",
            "table": "dwd/consume",
            "primary_dataset_id": "dwd.consume",
            "affected_dataset_ids": ["dwd.consume"],
            "dt": "2026-11-20",
            "policy_version": "gate-v2",
        },
        scope=EvidenceScope(
            case_id="case-1",
            dt="2026-11-20",
            dataset_ids=("dwd.consume",),
        ),
    )


def _airflow_run() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.RUNTIME,
        subtype="airflow_run",
        authority=EvidenceAuthority.RUNTIME_OBSERVED,
        source_system="airflow",
        source_key="crt_daily_batch:manual__2026-11-20",
        summary="Airflow run failed",
        payload={
            "dag_run": {
                "dag_id": "crt_daily_batch",
                "dag_run_id": "manual__2026-11-20",
                "state": "failed",
                "start_date": "2026-11-20T01:00:00+00:00",
                "end_date": "2026-11-20T01:01:00+00:00",
            },
            "task_instances": [
                {
                    "task_id": "gate_dr",
                    "state": "success",
                    "try_number": 1,
                    "start_date": "2026-11-20T01:00:10+00:00",
                    "end_date": "2026-11-20T01:00:20+00:00",
                },
                {
                    "task_id": "dwd",
                    "state": "failed",
                    "try_number": 2,
                    "start_date": "2026-11-20T01:00:30+00:00",
                    "end_date": "2026-11-20T01:00:50+00:00",
                },
            ],
            "task_logs": {"dwd": "任务失败日志摘要"},
        },
        scope=EvidenceScope(
            case_id="case-1",
            dt="2026-11-20",
            component_ids=("crt_daily_batch",),
        ),
    )


def _generator_run() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.RUNTIME,
        subtype="generator_run",
        authority=EvidenceAuthority.RUNTIME_OBSERVED,
        source_system="generator",
        source_key="generator:run-1",
        summary="Generator completed",
        payload={
            "run_id": "run-1",
            "run_name": "observation",
            "stop_reason": "target_event_days",
            "generated_events": 100,
            "generated_truths": 8,
            "sim_elapsed_seconds": 172800.0,
            "load_tier": "steady",
            "distribution_strategy": "hybrid",
            "injections": {"chaos_a1_bursts": 1},
        },
        scope=EvidenceScope(
            case_id="case-1",
            dt="2026-11-20",
            component_ids=("crt-generator",),
        ),
    )


def _planned_lineage() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.LINEAGE,
        subtype="planned",
        authority=EvidenceAuthority.PLANNED_DESIGN,
        source_system="crt-planned-lineage",
        source_key="planned-v1",
        summary="planned lineage",
        payload={
            "schema_version": "1.0",
            "lineage_type": "planned",
            "datasets": {
                "ods.events": {},
                "dwd.consume": {},
            },
            "edges": {"dwd.consume": ["ods.events"]},
            "gate_tables": {"IV-1-03": {}},
        },
        scope=EvidenceScope(case_id="case-1", dt="2026-11-20"),
    )


def _lineage_status() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.LINEAGE,
        subtype="producer_status",
        authority=EvidenceAuthority.RUNTIME_OBSERVED,
        source_system="crt-openlineage-producer",
        source_key="run-1:crt-gate:local-1:completed",
        summary="OpenLineage producer completed",
        payload={
            "state": "completed",
            "component": "crt-gate",
            "pipeline_run_id": "run-1",
            "spark_application_id": "local-1",
            "long_running": False,
        },
        scope=EvidenceScope(
            case_id="case-1",
            dt="2026-11-20",
            component_ids=("crt-gate",),
        ),
    )


def _lineage_event() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.LINEAGE,
        subtype="openlineage_complete",
        authority=EvidenceAuthority.RUNTIME_OBSERVED,
        source_system="openlineage-spark",
        source_key="run-1:openlineage-run-1:COMPLETE",
        summary="OpenLineage complete",
        payload={
            "openlineage_event": {
                "eventType": "COMPLETE",
                "eventTime": "2026-11-20T01:01:00+00:00",
                "job": {"namespace": "crt", "name": "crt_gate"},
                "run": {"runId": "openlineage-run-1"},
            },
            "canonical_input_dataset_ids": ["ods.events"],
            "canonical_output_dataset_ids": ["dwd.consume", "unknown.dataset"],
        },
        scope=EvidenceScope(
            case_id="case-1",
            dt="2026-11-20",
            component_ids=("crt-gate",),
        ),
    )


def _spark_application_with_issue(issue: CollectionIssue) -> EvidenceItem:
    item = _spark_application()
    return item.model_copy(update={"issues": (issue,)})


def _spark_application() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.RUNTIME,
        subtype="spark_application",
        authority=EvidenceAuthority.RUNTIME_OBSERVED,
        source_system="spark-history",
        source_key="local-1:crt-gate",
        summary="Spark application completed",
        payload={
            "application": {
                "id": "local-1",
                "name": "crt-gate",
                "attempts": [
                    {
                        "attemptId": "1",
                        "startTime": "2026-11-20T01:00:00+00:00",
                        "endTime": "2026-11-20T01:01:00+00:00",
                        "lastUpdated": "2026-11-20T01:01:00+00:00",
                        "duration": 60000,
                        "sparkUser": "root",
                        "completed": True,
                        "appSparkVersion": "3.5.3",
                    }
                ],
            },
            "jobs": [
                {
                    "jobId": 3,
                    "name": "save manifest",
                    "status": "succeeded",
                    "submissionTime": "2026-11-20T01:00:10+00:00",
                    "completionTime": "2026-11-20T01:00:20+00:00",
                    "stageIds": [5],
                    "numTasks": 4,
                    "numActiveTasks": 0,
                    "numCompletedTasks": 4,
                    "numFailedTasks": 0,
                    "numKilledTasks": 0,
                }
            ],
            "stages": [
                {
                    "stageId": 5,
                    "attemptId": 0,
                    "name": "write output",
                    "status": "failed",
                    "submissionTime": "2026-11-20T01:00:10+00:00",
                    "completionTime": "2026-11-20T01:00:20+00:00",
                    "failureReason": "task failed",
                    "numTasks": 4,
                    "numActiveTasks": 0,
                    "numCompleteTasks": 3,
                    "numFailedTasks": 1,
                    "numKilledTasks": 0,
                }
            ],
        },
        scope=EvidenceScope(
            case_id="case-1",
            dt="2026-11-20",
            component_ids=("local-1",),
        ),
        raw_refs=("spark-history://applications/local-1",),
    )


def _bundle(*items: EvidenceItem) -> EvidenceBundle:
    return EvidenceBundle(
        bundle_id="bundle-0123456789abcdef01234567",
        case_id="case-1",
        collection_id="collection-1",
        status="complete",
        items=items,
        coverage=(),
        issues=(),
    )


def _case(
    *,
    airflow_dag_id: str | None = None,
    airflow_run_id: str | None = None,
) -> AgentCase:
    return AgentCase(
        case_id="case-1",
        trigger_type="gate_run",
        target_dt=date(2026, 11, 20),
        gate_run_id="gate-1",
        airflow_dag_id=airflow_dag_id,
        airflow_run_id=airflow_run_id,
    )
