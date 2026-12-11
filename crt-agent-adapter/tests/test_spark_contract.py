from __future__ import annotations

from types import SimpleNamespace

import pytest

from crt_agent_adapter.spark import SparkSqlExecutor


class _Frame:
    def __init__(self, rows: list[object]) -> None:
        self._rows = rows

    def limit(self, count: int) -> _Frame:
        assert count == 11
        return self

    def collect(self) -> list[object]:
        return self._rows


class _Spark:
    def __init__(self) -> None:
        self.sql_text: str | None = None

    def sql(self, statement: str) -> _Frame:
        self.sql_text = statement
        return _Frame([SimpleNamespace(asDict=lambda recursive=True: {"value": 1})])


def test_spark_sql_executor_is_bounded_and_read_only() -> None:
    spark = _Spark()
    executor = SparkSqlExecutor(spark, max_rows=10)

    rows = executor.execute("SELECT 1 AS value")

    assert rows == [{"value": 1}]
    assert spark.sql_text == "SELECT 1 AS value"
    with pytest.raises(ValueError, match="read-only"):
        executor.execute("DELETE FROM orders")
