"""类型化的 planned lineage manifest 与 observed lineage 事件。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict


class DatasetDefinition(BaseModel):
    """planned lineage 中的 Dataset 元数据。"""

    model_config = ConfigDict(extra="allow")

    layer: str
    canonical_name: str
    aliases: list[str] = []
    lake_path: str
    trino_name: str


class GateTableMapping(BaseModel):
    """Gate 的主表和影响表映射。"""

    model_config = ConfigDict(extra="allow")

    primary: str
    affected: list[str] = []


class PlannedLineageArtifact(BaseModel):
    """planned lineage canonical manifest。"""

    model_config = ConfigDict(extra="allow")

    schema_version: str
    lineage_type: Literal["planned"]
    datasets: dict[str, DatasetDefinition]
    edges: dict[str, list[str]]
    gate_tables: dict[str, GateTableMapping]


class ObservedLineageEvent(BaseModel):
    """CRT 运行时埋点输出的 lineage 事件结构。"""

    model_config = ConfigDict(extra="allow")

    run_id: str
    dataset_id: str
    direction: Literal["read", "write"]
    operation: str
    observed_at: str
    application_id: str | None = None
    producer: str = "crt"
    source_ref: str | None = None
