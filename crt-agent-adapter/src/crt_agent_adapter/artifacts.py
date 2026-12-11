"""Artifact transports used to read normalized external Gate results."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Protocol

from .contracts import GateResultSourceSpec


class ArtifactReader(Protocol):
    """Read one normalized artifact as text."""

    async def read_text(self, location: str) -> str: ...


class LocalArtifactReader:
    """Read local files without introducing HDFS/object-store dependencies."""

    async def read_text(self, location: str) -> str:
        return await asyncio.to_thread(self._read_text_sync, location)

    @staticmethod
    def _read_text_sync(location: str) -> str:
        path = Path(location)
        if not path.is_file():
            raise ValueError(f"Artifact not found: {path}")
        return path.read_text(encoding="utf-8")


class SparkTextArtifactReader:
    """Read text artifacts through Spark, including HDFS/S3 Spark paths."""

    def __init__(self, spark: object) -> None:
        self._spark = spark

    async def read_text(self, location: str) -> str:
        return await asyncio.to_thread(self._read_text_sync, location)

    def _read_text_sync(self, location: str) -> str:
        frame = self._spark.read.text(location)  # type: ignore[attr-defined]
        rows = frame.collect()
        if len(rows) != 1:
            raise ValueError(
                f"Expected one JSON artifact at {location}, found {len(rows)} text rows"
            )
        return str(rows[0][0])


def build_artifact_reader(
    spec: GateResultSourceSpec, spark: object | None = None
) -> ArtifactReader:
    if spec.kind == "local_json":
        return LocalArtifactReader()
    if spec.kind == "spark_text_json":
        if spark is None:
            raise ValueError("spark_text_json requires a Spark session")
        return SparkTextArtifactReader(spark)
    raise ValueError(f"Unsupported artifact kind: {spec.kind}")
