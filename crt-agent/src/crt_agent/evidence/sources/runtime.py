"""把 Airflow、Spark History 和 Generator 清单接入统一证据层。"""

from __future__ import annotations

import asyncio
from typing import Any

from crt_agent.providers.runtime import (
    AirflowClient,
    GeneratorManifestReader,
    SparkHistoryClient,
)

from ..models import (
    CollectionIssue,
    EvidenceAuthority,
    EvidenceCollectionRequest,
    EvidenceItem,
    EvidenceType,
    IssueSeverity,
)
from ..source import EvidenceSource, SourceEvidence
from .common import collection_issue, parse_datetime, scope_for


class RuntimeEvidenceSource(EvidenceSource):
    """采集“组件实际怎么运行”的证据。

    三个客户端都可以独立注入，也可以是 None。缺少某个客户端时，本来源会
    保留已经采到的运行事实，并明确记录没有覆盖到的组件。
    """

    def __init__(
        self,
        *,
        airflow: AirflowClient | None = None,
        spark_history: SparkHistoryClient | None = None,
        generator_manifest: GeneratorManifestReader | None = None,
    ) -> None:
        self._airflow = airflow
        self._spark_history = spark_history
        self._generator_manifest = generator_manifest or GeneratorManifestReader()

    @property
    def source_name(self) -> str:
        return "runtime"

    @property
    def evidence_type(self) -> EvidenceType:
        return EvidenceType.RUNTIME

    async def collect(self, request: EvidenceCollectionRequest) -> SourceEvidence:
        tasks = [
            self._collect_airflow(request),
            self._collect_spark(request),
            self._collect_generator(request),
        ]
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)

        items: list[EvidenceItem] = []
        issues: list[CollectionIssue] = []
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                issues.append(
                    collection_issue(
                        "RUNTIME_COMPONENT_READ_FAILED",
                        self.source_name,
                        f"一个运行组件读取失败：{outcome}",
                        self.evidence_type,
                        severity=IssueSeverity.ERROR,
                    )
                )
                continue
            outcome_items, outcome_issues = outcome
            items.extend(outcome_items)
            issues.extend(outcome_issues)

        if items:
            return SourceEvidence(
                source_name=self.source_name,
                evidence_type=self.evidence_type,
                items=tuple(items),
                issues=tuple(issues),
            )
        if not issues:
            issues.append(
                collection_issue(
                    "RUNTIME_INPUTS_EMPTY",
                    self.source_name,
                    "请求中没有 Airflow、Spark 或 Generator 运行标识",
                    self.evidence_type,
                    severity=IssueSeverity.ERROR,
                )
            )
        return SourceEvidence(
            source_name=self.source_name,
            evidence_type=self.evidence_type,
            issues=tuple(issues),
        )

    async def _collect_airflow(
        self,
        request: EvidenceCollectionRequest,
    ) -> tuple[list[EvidenceItem], list[CollectionIssue]]:
        if request.airflow_dag_id is None or request.airflow_run_id is None:
            return [], []
        if self._airflow is None:
            return [], [
                collection_issue(
                    "AIRFLOW_CLIENT_MISSING",
                    self.source_name,
                    "请求包含 Airflow 运行标识，但没有配置 AirflowClient",
                    self.evidence_type,
                    severity=IssueSeverity.ERROR,
                )
            ]

        dag_run = await self._airflow.get_dag_run(
            request.airflow_dag_id,
            request.airflow_run_id,
        )
        tasks = await self._airflow.list_task_instances(
            request.airflow_dag_id,
            request.airflow_run_id,
        )
        task_logs: dict[str, str] = {}
        if request.include_airflow_task_logs:
            failed_tasks = [
                task for task in tasks if task.get("state") in {"failed", "upstream_failed"}
            ][:20]
            for task in failed_tasks:
                task_id = str(task.get("task_id", ""))
                try_number = int(task.get("try_number", 1))
                try:
                    text = await self._airflow.get_task_log(
                        request.airflow_dag_id,
                        request.airflow_run_id,
                        task_id,
                        try_number,
                    )
                    task_logs[task_id] = text[-50_000:]
                except Exception as exc:
                    task_logs[task_id] = f"<日志读取失败：{exc}>"
        source_key = (
            f"{request.airflow_dag_id}:{request.airflow_run_id}:{dag_run.get('start_date', '')}"
        )
        item = EvidenceItem.build(
            evidence_type=self.evidence_type,
            subtype="airflow_run",
            authority=EvidenceAuthority.RUNTIME_OBSERVED,
            source_system="airflow",
            source_key=source_key,
            summary=(
                f"Airflow {request.airflow_dag_id}/{request.airflow_run_id} "
                f"状态={dag_run.get('state', 'unknown')}，task 数={len(tasks)}"
            ),
            payload={
                "dag_run": dag_run,
                "task_instances": tasks,
                "task_logs": task_logs,
            },
            scope=scope_for(
                request,
                component_ids=(request.airflow_dag_id,),
            ),
            raw_refs=(f"airflow://{request.airflow_dag_id}/dagRuns/{request.airflow_run_id}",),
            observed_at=parse_datetime(dag_run.get("start_date")),
        )
        return [item], []

    async def _collect_spark(
        self,
        request: EvidenceCollectionRequest,
    ) -> tuple[list[EvidenceItem], list[CollectionIssue]]:
        if not request.spark_application_ids:
            return [], []
        if self._spark_history is None:
            return [], [
                collection_issue(
                    "SPARK_HISTORY_CLIENT_MISSING",
                    self.source_name,
                    "请求包含 Spark application，但没有配置 SparkHistoryClient",
                    self.evidence_type,
                    severity=IssueSeverity.ERROR,
                )
            ]
        spark_history = self._spark_history

        async def one(app_id: str) -> tuple[EvidenceItem, list[CollectionIssue]]:
            application = await spark_history.get_application(app_id)
            jobs = await spark_history.jobs(app_id)
            stages = await spark_history.stages(app_id, summaries=True)
            attempts = application.get("attempts")
            first_attempt = attempts[0] if isinstance(attempts, list) and attempts else {}
            start_time = first_attempt.get("startTime") if isinstance(first_attempt, dict) else None
            if start_time is None:
                start_time = application.get("startTime")
            item = EvidenceItem.build(
                evidence_type=self.evidence_type,
                subtype="spark_application",
                authority=EvidenceAuthority.RUNTIME_OBSERVED,
                source_system="spark-history",
                source_key=f"{app_id}:{application.get('name', '')}",
                summary=(
                    f"Spark application {app_id} 状态="
                    f"{application.get('state', 'unknown')}，"
                    f"jobs={len(jobs)}，stages={len(stages)}"
                ),
                payload={
                    "application": application,
                    "jobs": jobs,
                    "stages": stages,
                },
                scope=scope_for(
                    request,
                    component_ids=(app_id,),
                ),
                raw_refs=(f"spark-history://applications/{app_id}",),
                observed_at=parse_datetime(start_time),
            )
            return item, []

        outcomes = await asyncio.gather(
            *(one(app_id) for app_id in request.spark_application_ids),
            return_exceptions=True,
        )
        items: list[EvidenceItem] = []
        issues: list[CollectionIssue] = []
        for app_id, outcome in zip(
            request.spark_application_ids,
            outcomes,
            strict=True,
        ):
            if isinstance(outcome, BaseException):
                issues.append(
                    collection_issue(
                        "SPARK_APPLICATION_READ_FAILED",
                        self.source_name,
                        f"Spark application {app_id} 读取失败：{outcome}",
                        self.evidence_type,
                        severity=IssueSeverity.ERROR,
                    )
                )
                continue
            item, item_issues = outcome
            items.append(item)
            issues.extend(item_issues)
        return items, issues

    async def _collect_generator(
        self,
        request: EvidenceCollectionRequest,
    ) -> tuple[list[EvidenceItem], list[CollectionIssue]]:
        if request.generator_manifest_path is None:
            return [], []
        payload = dict(await self._generator_manifest.read(request.generator_manifest_path))
        payload.pop("injections", None)
        run_id = _dict_value(payload, "run_id")
        item = EvidenceItem.build(
            evidence_type=self.evidence_type,
            subtype="generator_run",
            authority=EvidenceAuthority.RUNTIME_OBSERVED,
            source_system="generator",
            source_key=f"{request.generator_manifest_path}:{run_id}",
            summary=(
                f"Generator run={run_id or 'unknown'}，"
                f"停止原因={payload.get('stop_reason', 'unknown')}"
            ),
            payload=payload,
            scope=scope_for(
                request,
                run_ids={"generator": run_id} if run_id else {},
                component_ids=("crt-generator",),
            ),
            raw_refs=(request.generator_manifest_path,),
            observed_at=parse_datetime(payload.get("finished_at")),
        )
        return [item], []


def _dict_value(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    return str(value) if value is not None else ""
