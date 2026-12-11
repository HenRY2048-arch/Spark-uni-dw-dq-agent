"""Declarative contracts for external CRT Agent profiles."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class WarehouseKind(StrEnum):
    HIVE = "hive"
    SPARK_LAKEHOUSE = "spark_lakehouse"
    JDBC = "jdbc"


class DatasetFormat(StrEnum):
    HIVE = "hive"
    DELTA = "delta"
    ICEBERG = "iceberg"
    PARQUET = "parquet"
    JSON = "json"
    CSV = "csv"
    JDBC = "jdbc"
    SQL = "sql"


class SparkSettings(BaseModel):
    """Spark submission and session settings owned by the adapter."""

    model_config = ConfigDict(extra="forbid")

    master: str = "local[*]"
    remote: str | None = None
    app_name: str = "crt-agent-adapter"
    config: dict[str, str] = Field(default_factory=dict)


class WarehouseSettings(BaseModel):
    """Physical warehouse configuration shared by all datasets."""

    model_config = ConfigDict(extra="forbid")

    kind: WarehouseKind
    spark: SparkSettings = Field(default_factory=SparkSettings)
    options: dict[str, str] = Field(default_factory=dict)


class DatasetSpec(BaseModel):
    """One canonical Dataset and its physical Spark binding."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str
    layer: str
    aliases: tuple[str, ...] = ()
    format: DatasetFormat
    locator: str
    catalog: str | None = None
    depends_on: tuple[str, ...] = ()
    partition_columns: tuple[str, ...] = ()
    event_time_column: str | None = None
    options: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_identity(self) -> DatasetSpec:
        if not self.dataset_id.strip():
            raise ValueError("dataset_id must not be empty")
        if not self.locator.strip():
            raise ValueError("locator must not be empty")
        return self


class GateResultSourceSpec(BaseModel):
    """Location and transport of normalized external Gate results."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["local_json", "spark_text_json"] = "local_json"
    path_template: str
    options: dict[str, str] = Field(default_factory=dict)

    def path_for(self, gate_run_id: str) -> str:
        return self.path_template.format(gate_run_id=gate_run_id)


class MetricSpec(BaseModel):
    """External metric definition consumed by SemanticContext."""

    model_config = ConfigDict(extra="forbid")

    metric_id: str
    version: str = "1"
    name: str
    definition: str
    numerator: str
    denominator: str
    grain: str
    dims: str
    tier: int
    source_fields: str
    recomputable: bool = True
    truth_source: str = "—"
    nature: str = "业务"
    limitations: str = "—"
    query_table: str
    query_mode: str = "materialized"
    read_only: bool = True

    def payload(self) -> dict[str, Any]:
        return {
            **self.model_dump(mode="json"),
            "contract_version": self.version,
        }


class RuntimeSettings(BaseModel):
    """Optional external runtime evidence settings."""

    model_config = ConfigDict(extra="forbid")

    airflow_base_url: str | None = None
    airflow_username: str | None = None
    airflow_password: str | None = None
    spark_history_url: str | None = None
    spark_history_authorization: str | None = None
    include_airflow_task_logs: bool = False


class LineageSettings(BaseModel):
    """Optional lineage artifact locations."""

    model_config = ConfigDict(extra="forbid")

    planned_path: Path | None = None
    observed_directory: Path | None = None


class AgentSettings(BaseModel):
    """Adapter-owned Agent integration settings."""

    model_config = ConfigDict(extra="forbid")

    skills_dir: Path | None = None
    generated_dir: Path = Path(".generated")


class ProbeBackendSpec(BaseModel):
    """Optional Python plugin for governed semantic Probe execution."""

    model_config = ConfigDict(extra="forbid")

    entrypoint: str
    options: dict[str, str] = Field(default_factory=dict)


class AdapterProfile(BaseModel):
    """Top-level profile for one external warehouse."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["crt-agent-adapter-profile-v1"] = "crt-agent-adapter-profile-v1"
    profile_id: str
    domain: str
    warehouse: WarehouseSettings
    datasets: tuple[DatasetSpec, ...]
    semantic_catalog_path: Path
    metrics_path: Path | None = None
    gate_results: GateResultSourceSpec
    runtime: RuntimeSettings = Field(default_factory=RuntimeSettings)
    lineage: LineageSettings = Field(default_factory=LineageSettings)
    probe_backend: ProbeBackendSpec | None = None
    agent: AgentSettings = Field(default_factory=AgentSettings)

    @model_validator(mode="after")
    def validate_datasets(self) -> AdapterProfile:
        ids = [dataset.dataset_id for dataset in self.datasets]
        if len(ids) != len(set(ids)):
            raise ValueError("dataset_id must be unique")

        aliases: dict[str, str] = {}
        for dataset in self.datasets:
            names = (dataset.dataset_id, *dataset.aliases)
            for name in names:
                previous = aliases.get(name)
                if previous is not None and previous != dataset.dataset_id:
                    raise ValueError(
                        f"Dataset alias {name!r} belongs to both {previous!r} "
                        f"and {dataset.dataset_id!r}"
                    )
                aliases[name] = dataset.dataset_id

        dataset_ids = set(ids)
        for dataset in self.datasets:
            unknown = sorted(set(dataset.depends_on) - dataset_ids)
            if unknown:
                raise ValueError(
                    f"Dataset {dataset.dataset_id} has unknown dependencies: {unknown}"
                )
            if dataset.format == DatasetFormat.JDBC:
                jdbc_options = {**self.warehouse.options, **dataset.options}
                missing = {"url", "dbtable"} - jdbc_options.keys()
                if missing:
                    raise ValueError(
                        f"JDBC Dataset {dataset.dataset_id} is missing options: {sorted(missing)}"
                    )
        return self
