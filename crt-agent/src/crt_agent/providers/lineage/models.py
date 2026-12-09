"""计划血缘文件与运行时血缘事件的 Python 类型。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict


class DatasetDefinition(BaseModel):
    """计划血缘中的一张表及其别名和存储位置。"""

    model_config = ConfigDict(extra="allow")

    layer: str
    canonical_name: str
    aliases: list[str] = []
    lake_path: str
    trino_name: str


class GateTableMapping(BaseModel):
    """记录一个 Gate 对应哪些主表和影响表。"""

    model_config = ConfigDict(extra="allow")

    primary: str
    affected: list[str] = []


class PlannedLineageArtifact(BaseModel):
    """完整的计划血缘文件。"""

    model_config = ConfigDict(extra="allow")

    schema_version: str
    lineage_type: Literal["planned"]
    datasets: dict[str, DatasetDefinition]
    edges: dict[str, list[str]]
    gate_tables: dict[str, GateTableMapping]


class ObservedLineageEvent(BaseModel):
    """CRT 程序实际读写某张表时产生的一条记录。"""

    model_config = ConfigDict(extra="allow")

    run_id: str
    dataset_id: str
    direction: Literal["read", "write"]
    operation: str
    observed_at: str
    application_id: str | None = None
    producer: str = "crt"
    source_ref: str | None = None
