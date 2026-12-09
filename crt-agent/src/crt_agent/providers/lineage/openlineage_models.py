"""OpenLineage RunEvent 与 CRT 生产端状态的最小类型模型。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

OpenLineageEventType = Literal[
    "START",
    "RUNNING",
    "COMPLETE",
    "ABORT",
    "FAIL",
    "OTHER",
]


class OpenLineageDataset(BaseModel):
    """OpenLineage 输入或输出 Dataset。"""

    model_config = ConfigDict(extra="allow")

    namespace: str
    name: str
    facets: dict[str, Any] = Field(default_factory=dict)


class OpenLineageJob(BaseModel):
    """产生本次运行的任务。"""

    model_config = ConfigDict(extra="allow")

    namespace: str
    name: str
    facets: dict[str, Any] = Field(default_factory=dict)


class OpenLineageRun(BaseModel):
    """一次 OpenLineage Run 的身份。"""

    model_config = ConfigDict(extra="allow")

    runId: str
    facets: dict[str, Any] = Field(default_factory=dict)


class OpenLineageRunEvent(BaseModel):
    """OpenLineage 标准 RunEvent。"""

    model_config = ConfigDict(populate_by_name=True, extra="allow")

    eventType: OpenLineageEventType
    eventTime: datetime
    producer: str
    schemaURL: str
    job: OpenLineageJob
    run: OpenLineageRun
    inputs: list[OpenLineageDataset] = Field(default_factory=list)
    outputs: list[OpenLineageDataset] = Field(default_factory=list)


class ObservedLineageProducerStatus(BaseModel):
    """CRT 为 OpenLineage 生产端写的运行状态。"""

    model_config = ConfigDict(extra="allow")

    schema_version: str
    state: Literal["running", "completed", "stopped"]
    pipeline_run_id: str
    airflow_dag_id: str | None = None
    airflow_run_id: str | None = None
    component: str
    long_running: bool = False
    spark_application_id: str
    namespace: str
    event_file: str
    started_at: datetime
    updated_at: datetime
