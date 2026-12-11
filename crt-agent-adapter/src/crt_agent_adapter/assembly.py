"""Assemble unchanged CRT evidence infrastructure with external providers."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from crt_agent.config import AppSettings
from crt_agent.evidence.collector import EvidenceCollector
from crt_agent.evidence.factory import EvidenceRuntime
from crt_agent.evidence.sources import LineageEvidenceSource, RuntimeEvidenceSource
from crt_agent.evidence.store import SeaweedEvidenceStore
from crt_agent.persistence import Database, ObjectStore, build_database, build_object_store
from crt_agent.providers.runtime import AirflowClient, SparkHistoryClient
from pydantic import SecretStr

from .artifacts import build_artifact_reader
from .compiler import CompiledProfile
from .contracts import RuntimeSettings
from .evidence import ProfileGateEvidenceSource, ProfileSemanticEvidenceSource
from .probes import ProbeBinding, load_probe_binding
from .spark import SparkSessionFactory


@dataclass(frozen=True)
class AdapterEvidenceAssembly:
    """Objects required by the unchanged AgentNodes constructor."""

    settings: AppSettings
    database: Database
    object_store: ObjectStore
    evidence_store: SeaweedEvidenceStore
    runtime: EvidenceRuntime
    probe_binding: ProbeBinding | None


def build_adapter_evidence(
    compiled: CompiledProfile,
    *,
    settings: AppSettings,
) -> AdapterEvidenceAssembly:
    """Build an EvidenceRuntime whose sources are Profile-specific."""

    effective_settings = _effective_settings(compiled, settings)
    database = build_database(effective_settings)
    object_store = build_object_store(effective_settings)
    evidence_store = SeaweedEvidenceStore(object_store)

    spark = None
    if (
        compiled.loaded.profile.gate_results.kind == "spark_text_json"
        or compiled.loaded.profile.probe_backend is not None
    ):
        spark = SparkSessionFactory(compiled.loaded.profile.warehouse).create()
    probe_binding = load_probe_binding(
        compiled.loaded.profile.probe_backend,
        profile=compiled.loaded,
        spark=spark,
    )

    airflow: AirflowClient | None = None
    runtime_settings = compiled.loaded.profile.runtime
    if runtime_settings.airflow_base_url:
        airflow = AirflowClient(
            runtime_settings.airflow_base_url,
            username=runtime_settings.airflow_username,
            password=runtime_settings.airflow_password,
            timeout_seconds=effective_settings.http_timeout_seconds,
            max_response_bytes=effective_settings.http_max_response_bytes,
        )

    spark_history: SparkHistoryClient | None = None
    if runtime_settings.spark_history_url:
        spark_history = SparkHistoryClient(
            runtime_settings.spark_history_url,
            authorization=runtime_settings.spark_history_authorization,
            timeout_seconds=effective_settings.http_timeout_seconds,
            max_response_bytes=effective_settings.http_max_response_bytes,
        )

    collector = EvidenceCollector(
        (
            ProfileGateEvidenceSource(
                compiled,
                artifact_reader=build_artifact_reader(
                    compiled.loaded.profile.gate_results,
                    spark,
                ),
            ),
            RuntimeEvidenceSource(
                airflow=airflow,
                spark_history=spark_history,
            ),
            LineageEvidenceSource(),
            ProfileSemanticEvidenceSource(compiled),
        ),
        store=evidence_store,
    )

    closers: list[Callable[[], Awaitable[None]]] = [
        lambda: _async_close_database(database),
    ]
    if airflow is not None:
        closers.append(airflow.close)
    if spark_history is not None:
        closers.append(spark_history.close)
    if spark is not None:
        closers.append(lambda: _async_stop_spark(spark))
    if probe_binding is not None:
        closers.append(probe_binding.client.close)

    runtime = EvidenceRuntime(
        settings=effective_settings,
        database=database,
        cube_client=probe_binding.client if probe_binding is not None else None,
        collector=collector,
        closers=tuple(closers),
    )
    return AdapterEvidenceAssembly(
        settings=effective_settings,
        database=database,
        object_store=object_store,
        evidence_store=evidence_store,
        runtime=runtime,
        probe_binding=probe_binding,
    )


def _effective_settings(compiled: CompiledProfile, settings: AppSettings) -> AppSettings:
    runtime = compiled.loaded.profile.runtime
    updates: dict[str, object] = {
        "planned_lineage_path": compiled.planned_lineage_path,
    }
    if compiled.loaded.profile.lineage.observed_directory is not None:
        updates["observed_lineage_dir"] = compiled.loaded.profile.lineage.observed_directory
    updates.update(_runtime_updates(runtime))
    return settings.model_copy(update=updates)


def _runtime_updates(runtime: RuntimeSettings) -> dict[str, object]:
    updates: dict[str, object] = {}
    if runtime.airflow_base_url is not None:
        updates["airflow_base_url"] = runtime.airflow_base_url
    if runtime.airflow_username is not None:
        updates["airflow_username"] = runtime.airflow_username
    if runtime.airflow_password is not None:
        updates["airflow_password"] = SecretStr(runtime.airflow_password)
    if runtime.spark_history_url is not None:
        updates["spark_history_url"] = runtime.spark_history_url
    if runtime.spark_history_authorization is not None:
        updates["spark_history_authorization"] = SecretStr(runtime.spark_history_authorization)
    return updates


async def _async_close_database(database: Database) -> None:
    await asyncio.to_thread(database.dispose)


async def _async_stop_spark(spark: object) -> None:
    await asyncio.to_thread(spark.stop)  # type: ignore[attr-defined]
