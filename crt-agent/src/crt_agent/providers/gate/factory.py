"""根据应用配置构造 Gate 读取器。"""

from __future__ import annotations

from crt_agent.config import AppSettings
from crt_agent.persistence import build_object_store
from crt_agent.providers.probe import TrinoClient

from .artifact_reader import GateArtifactReader
from .dataset_resolver import GateDatasetResolver
from .ops_reader import GateOpsReader
from .provider import GateProvider


def build_gate_artifact_reader(settings: AppSettings) -> GateArtifactReader:
    """构造不带 Agent 输出 prefix 的读取器。"""
    lake_store = build_object_store(settings, prefix_override="")
    return GateArtifactReader(lake_store)


def build_gate_provider(
    settings: AppSettings,
    *,
    dataset_resolver: GateDatasetResolver | None = None,
) -> GateProvider:
    return GateProvider(
        build_gate_artifact_reader(settings),
        build_gate_ops_reader(settings),
        dataset_resolver,
    )


def build_gate_ops_reader(settings: AppSettings) -> GateOpsReader:
    trino = TrinoClient(
        settings.trino_base_url,
        user=settings.trino_user,
        catalog=settings.trino_catalog,
        schema=settings.trino_schema,
        timeout_seconds=settings.http_timeout_seconds,
        max_response_bytes=settings.http_max_response_bytes,
    )
    return GateOpsReader(trino, catalog=settings.trino_catalog)
