"""从配置或现成客户端装配证据采集运行环境。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from crt_agent.config import AppSettings
from crt_agent.persistence import Database, ObjectStore, build_database, build_object_store
from crt_agent.providers.gate import (
    GateArtifactReader,
    GateOpsReader,
    GateProvider,
    PlannedGateDatasetResolver,
)
from crt_agent.providers.lineage import PlannedLineageReader
from crt_agent.providers.probe import (
    CubeClient,
    ProbeDefinition,
    ProbeProvider,
    ProbeRegistry,
    TrinoClient,
    build_cube_client,
    build_trino_client,
)
from crt_agent.providers.runtime import AirflowClient, SparkHistoryClient
from crt_agent.providers.semantic import DatabaseGateSemanticReader, MetricDictionaryReader

from .collector import EvidenceCollector
from .models import (
    EvidenceCollectionRequest,
    EvidenceType,
    ProbeCollectionRequest,
    QualityWindow,
)
from .source import EvidenceSource
from .sources import (
    GateEvidenceSource,
    HistoryEvidenceSource,
    LineageEvidenceSource,
    ProbeEvidenceSource,
    RuntimeEvidenceSource,
    SemanticEvidenceSource,
)
from .store import SeaweedEvidenceStore


def build_default_evidence_collector(
    *,
    object_store: ObjectStore,
    gate_provider: GateProvider,
    trino: TrinoClient | None = None,
    trino_catalog: str = "delta_lake",
    airflow: AirflowClient | None = None,
    spark_history: SparkHistoryClient | None = None,
    semantic_gate_reader: DatabaseGateSemanticReader | None = None,
    probe_definitions: tuple[ProbeDefinition, ...] = (),
    extra_sources: tuple[EvidenceSource, ...] = (),
) -> EvidenceCollector:
    """装配项目内置六类证据来源。

    Trino、Airflow 和 Spark 客户端可以为空。为空时，对应来源会明确报告
    “没有配置”，不会把缺失证据误判成已经完整采集。
    """

    sources: list[EvidenceSource] = [
        GateEvidenceSource(gate_provider),
        RuntimeEvidenceSource(
            airflow=airflow,
            spark_history=spark_history,
        ),
        LineageEvidenceSource(),
        SemanticEvidenceSource(
            database_gate_semantics=semantic_gate_reader,
            metric_dictionary=(
                MetricDictionaryReader(trino, catalog=trino_catalog) if trino is not None else None
            ),
        ),
        HistoryEvidenceSource(),
    ]
    if trino is not None:
        sources.append(
            ProbeEvidenceSource(
                ProbeProvider(
                    trino,
                    ProbeRegistry(list(probe_definitions)),
                    object_store=object_store,
                )
            )
        )
    sources.extend(extra_sources)

    return EvidenceCollector(
        sources,
        store=SeaweedEvidenceStore(object_store),
    )


class EvidenceRuntime:
    """保存 Collector、配置和需要关闭的只读客户端。"""

    def __init__(
        self,
        *,
        settings: AppSettings,
        database: Database,
        cube_client: CubeClient | None,
        collector: EvidenceCollector,
        closers: tuple[Callable[[], Awaitable[None]], ...],
    ) -> None:
        self.settings = settings
        self.database = database
        self.cube_client = cube_client
        self.collector = collector
        self._closers = closers

    def build_request(
        self,
        *,
        case_id: str,
        collection_id: str,
        pipeline_run_id: str,
        target_dt: str | None,
        gate_run_id: str | None,
        airflow_dag_id: str | None = None,
        airflow_run_id: str | None = None,
        spark_application_ids: tuple[str, ...] = (),
        generator_manifest_path: str | None = None,
        focus_finding_ids: tuple[str, ...] = (),
        include_partition_status: bool = True,
        include_airflow_task_logs: bool = False,
        metric_dictionary_enabled: bool = True,
        stream_windows: tuple[QualityWindow, ...] = (),
        probe_requests: tuple[ProbeCollectionRequest, ...] = (),
        history_paths: tuple[str, ...] = (),
    ) -> EvidenceCollectionRequest:
        """从配置补齐 planned/observed lineage 路径，生成采集请求。"""

        observed_path = self.settings.observed_lineage_dir / f"pipeline_run_id={pipeline_run_id}"
        return EvidenceCollectionRequest(
            case_id=case_id,
            collection_id=collection_id,
            pipeline_run_id=pipeline_run_id,
            target_dt=target_dt,
            gate_run_id=gate_run_id,
            focus_finding_ids=focus_finding_ids,
            include_partition_status=include_partition_status,
            airflow_dag_id=airflow_dag_id,
            airflow_run_id=airflow_run_id,
            spark_application_ids=spark_application_ids,
            generator_manifest_path=generator_manifest_path,
            include_airflow_task_logs=include_airflow_task_logs,
            planned_lineage_path=str(self.settings.planned_lineage_path),
            observed_lineage_path=(str(observed_path) if observed_path.exists() else None),
            gate_semantic_directory=(
                str(self.settings.gate_semantic_directory)
                if self.settings.gate_semantic_directory is not None
                else None
            ),
            metric_dictionary_enabled=metric_dictionary_enabled,
            stream_windows=stream_windows,
            probe_requests=probe_requests,
            history_paths=history_paths,
            required_evidence_types=(
                EvidenceType.GATE,
                EvidenceType.RUNTIME,
                EvidenceType.LINEAGE,
                EvidenceType.SEMANTIC,
            ),
        )

    async def close(self) -> None:
        """释放本对象创建的 HTTP/Trino 客户端。"""

        await asyncio.gather(*(closer() for closer in self._closers))


async def build_evidence_runtime(
    settings: AppSettings,
    *,
    probe_definitions: tuple[ProbeDefinition, ...] = (),
    extra_sources: tuple[EvidenceSource, ...] = (),
) -> EvidenceRuntime:
    """根据应用配置装配真实证据采集运行环境。"""

    object_store = build_object_store(settings)
    database = build_database(settings)
    gate_trino = build_trino_client(settings)
    planned_lineage = await PlannedLineageReader().read(settings.planned_lineage_path)
    gate_provider = GateProvider(
        GateArtifactReader(build_object_store(settings, prefix_override="")),
        GateOpsReader(gate_trino, catalog=settings.trino_catalog),
        PlannedGateDatasetResolver(planned_lineage),
    )
    trino = build_trino_client(settings)
    cube_client = build_cube_client(settings)

    airflow = (
        AirflowClient(
            settings.airflow_base_url,
            username=settings.airflow_username,
            password=(
                settings.airflow_password.get_secret_value()
                if settings.airflow_password is not None
                else None
            ),
            timeout_seconds=settings.http_timeout_seconds,
            max_response_bytes=settings.http_max_response_bytes,
        )
        if settings.airflow_base_url is not None
        else None
    )
    spark_history = (
        SparkHistoryClient(
            settings.spark_history_url,
            authorization=(
                settings.spark_history_authorization.get_secret_value()
                if settings.spark_history_authorization is not None
                else None
            ),
            timeout_seconds=settings.http_timeout_seconds,
            max_response_bytes=settings.http_max_response_bytes,
        )
        if settings.spark_history_url is not None
        else None
    )

    collector = build_default_evidence_collector(
        object_store=object_store,
        gate_provider=gate_provider,
        trino=trino,
        trino_catalog=settings.trino_catalog,
        airflow=airflow,
        spark_history=spark_history,
        semantic_gate_reader=DatabaseGateSemanticReader(database),
        probe_definitions=probe_definitions,
        extra_sources=extra_sources,
    )
    closers: list[Callable[[], Awaitable[None]]] = [
        gate_trino.close,
        trino.close,
        lambda: _async_close_database(database),
    ]
    if airflow is not None:
        closers.append(airflow.close)
    if spark_history is not None:
        closers.append(spark_history.close)
    if cube_client is not None:
        closers.append(cube_client.close)
    return EvidenceRuntime(
        settings=settings,
        database=database,
        cube_client=cube_client,
        collector=collector,
        closers=tuple(closers),
    )


async def _async_close_database(database: Database) -> None:
    await asyncio.to_thread(database.dispose)
