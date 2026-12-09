"""根据 Gate ID 查找它对应的主表和影响表。"""

from __future__ import annotations

from typing import Protocol

from crt_agent.providers.lineage.models import PlannedLineageArtifact

from .provider_models import DatasetReference


class GateDatasetResolver(Protocol):
    """定义一个查找 Gate 对应表的接口。"""

    def resolve(self, gate_id: str, table_alias: str) -> DatasetReference: ...


class EmptyGateDatasetResolver:
    """暂时不解析表名，只记录哪些名字没解析出来。"""

    def resolve(self, gate_id: str, table_alias: str) -> DatasetReference:
        return DatasetReference(unresolved_aliases=[table_alias])


class PlannedGateDatasetResolver:
    """从计划血缘文件中读取 Gate 与表的对应关系。"""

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
