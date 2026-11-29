"""从静态文件或 semantic/metric_dict 读取语义元数据。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from crt_agent.providers.probe import TrinoClient

from .models import GateSemanticSpec, MetricDefinitionRecord


class StaticGateSemanticReader:
    """用于版本化 Gate YAML/JSON 文件的开发期适配器。"""

    async def read(self, path: str | Path) -> GateSemanticSpec:
        return await asyncio.to_thread(self._read_sync, Path(path))

    async def read_directory(self, directory: str | Path) -> list[GateSemanticSpec]:
        return await asyncio.to_thread(self._read_directory_sync, Path(directory))

    @staticmethod
    def _read_sync(path: Path) -> GateSemanticSpec:
        try:
            text = path.read_text(encoding="utf-8")
        except FileNotFoundError as exc:
            raise ValueError(f"Gate semantic file not found: {path}") from exc
        try:
            payload: Any = (
                json.loads(text) if path.suffix.lower() == ".json" else yaml.safe_load(text)
            )
            return GateSemanticSpec.model_validate(payload)
        except (json.JSONDecodeError, yaml.YAMLError, ValidationError) as exc:
            raise ValueError(f"Invalid Gate semantic file {path}: {exc}") from exc

    @staticmethod
    def _read_directory_sync(directory: Path) -> list[GateSemanticSpec]:
        if not directory.is_dir():
            raise ValueError(f"Gate semantic directory not found: {directory}")
        paths = sorted(
            path
            for path in directory.iterdir()
            if path.is_file() and path.suffix.lower() in {".json", ".yaml", ".yml"}
        )
        specs = [StaticGateSemanticReader._read_sync(path) for path in paths]
        seen: set[str] = set()
        for spec in specs:
            key = f"{spec.gate_id}@{spec.version}"
            if key in seen:
                raise ValueError(f"Duplicate Gate semantic version: {key}")
            seen.add(key)
        return specs


class MetricDictionaryReader:
    """通过 Trino 读取 semantic/metric_dict。"""

    def __init__(self, trino: TrinoClient, *, catalog: str = "delta_lake") -> None:
        self._trino = trino
        self._catalog = catalog

    async def read_all(self) -> list[MetricDefinitionRecord]:
        sql = (
            "SELECT metric_id, name, definition, numerator, denominator, grain, dims, "
            "tier, source_fields, recomputable, truth_source, nature, limitations, "
            "query_table, query_mode, read_only, contract_version "
            f"FROM {self._catalog}.semantic.metric_dict ORDER BY metric_id"
        )
        result = await self._trino.execute(sql)
        return [MetricDefinitionRecord.model_validate(row) for row in result.as_dicts()]
