"""Gate ID 到 Dataset 引用的可替换解析器。"""

from __future__ import annotations

from typing import Protocol

from crt_agent.providers.lineage.models import PlannedLineageArtifact

from .provider_models import DatasetReference


class GateDatasetResolver(Protocol):
    """Gate 与 Dataset 映射接口。"""

    def resolve(self, gate_id: str, table_alias: str) -> DatasetReference: ...


class EmptyGateDatasetResolver:
    """不解析任何 Dataset 的占位实现。"""

    def resolve(self, gate_id: str, table_alias: str) -> DatasetReference:
        return DatasetReference(unresolved_aliases=[table_alias])


class PlannedGateDatasetResolver:
    """使用 planned lineage manifest 中的 Gate 映射。"""

    def __init__(self, lineage: PlannedLineageArtifact) -> None:
        self._gate_tables = lineage.gate_tables

    def resolve(self, gate_id: str, table_alias: str) -> DatasetReference:
        mapping = self._gate_tables.get(gate_id)
        if mapping is None:
            return DatasetReference(unresolved_aliases=[table_alias])
        return DatasetReference(
            primary_dataset_id=mapping.primary,
            affected_dataset_ids=list(mapping.affected),
        )
