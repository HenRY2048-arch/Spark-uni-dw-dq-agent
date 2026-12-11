"""Spark session creation, Dataset resolution and bounded read-only SQL."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from .contracts import DatasetFormat, DatasetSpec, WarehouseSettings

_READ_ONLY_START = re.compile(r"^(select|with|show|describe|explain)\b", re.IGNORECASE)
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|create|drop|alter|truncate|grant|revoke|call|"
    r"overwrite|save|insertInto|saveAsTable)\b",
    re.IGNORECASE,
)


class SparkSessionFactory:
    """Create or connect to the developer-owned Spark execution environment."""

    def __init__(self, settings: WarehouseSettings) -> None:
        self._settings = settings

    def create(self) -> Any:
        try:
            from pyspark.sql import SparkSession
        except ImportError as exc:
            raise RuntimeError(
                "Spark support requires the 'spark' extra: uv sync --extra spark"
            ) from exc

        spark_settings = self._settings.spark
        if spark_settings.remote:
            builder = SparkSession.builder.remote(spark_settings.remote)
        else:
            builder = SparkSession.builder.master(spark_settings.master)
        builder = builder.appName(spark_settings.app_name)
        for key, value in spark_settings.config.items():
            builder = builder.config(key, value)
        for key, value in self._settings.options.items():
            if key.startswith("spark."):
                builder = builder.config(key, value)
        return builder.getOrCreate()


class SparkDatasetResolver:
    """Resolve one canonical Dataset ID to a Spark DataFrame."""

    def __init__(self, spark: Any, *, warehouse: WarehouseSettings) -> None:
        self._spark = spark
        self._warehouse = warehouse

    def read(self, dataset: DatasetSpec) -> Any:
        if dataset.format == DatasetFormat.HIVE:
            return self._spark.table(dataset.locator)
        if dataset.format == DatasetFormat.SQL:
            return self._spark.sql(dataset.locator)
        if dataset.format == DatasetFormat.JDBC:
            return self._read_jdbc(dataset)

        reader = self._spark.read.format(dataset.format.value)
        options = {**self._warehouse.options, **dataset.options}
        for key, value in options.items():
            if key.startswith("spark."):
                continue
            reader = reader.option(key, value)
        return reader.load(dataset.locator)

    def _read_jdbc(self, dataset: DatasetSpec) -> Any:
        options = {**self._warehouse.options, **dataset.options}
        missing = {"url", "dbtable"} - options.keys()
        if missing:
            raise ValueError(
                f"JDBC dataset {dataset.dataset_id} is missing options: {sorted(missing)}"
            )
        reader = self._spark.read.format("jdbc")
        for key, value in options.items():
            reader = reader.option(key, value)
        for key in (
            "partitionColumn",
            "lowerBound",
            "upperBound",
            "numPartitions",
            "fetchsize",
            "queryTimeout",
        ):
            if key in dataset.options:
                reader = reader.option(key, dataset.options[key])
        return reader.load()


class SparkSqlExecutor:
    """Execute one bounded read-only Spark SQL statement."""

    def __init__(self, spark: Any, *, max_rows: int = 1_000) -> None:
        if max_rows <= 0:
            raise ValueError("max_rows must be positive")
        self._spark = spark
        self._max_rows = max_rows

    def execute(
        self,
        statement: str,
        *,
        parameters: Mapping[str, object] | None = None,
        max_rows: int | None = None,
    ) -> list[dict[str, Any]]:
        sql = _assert_read_only(statement)
        row_limit = min(max_rows or self._max_rows, self._max_rows)
        args = dict(parameters or {})
        frame = self._spark.sql(sql, args) if args else self._spark.sql(sql)
        rows = frame.limit(row_limit + 1).collect()
        if len(rows) > row_limit:
            raise ValueError(f"Spark query exceeded max_rows={row_limit}")
        return [row.asDict(recursive=True) for row in rows]


def _assert_read_only(statement: str) -> str:
    sql = statement.strip()
    while sql.startswith("--"):
        _, _, sql = sql.partition("\n")
        sql = sql.lstrip()
    if not sql:
        raise ValueError("SQL statement is empty")
    if sql.endswith(";"):
        sql = sql[:-1].rstrip()
    if ";" in sql:
        raise ValueError("Multiple SQL statements are not allowed")
    if not _READ_ONLY_START.match(sql) or _FORBIDDEN.search(sql):
        raise ValueError("Only one read-only Spark SQL statement is allowed")
    return sql
