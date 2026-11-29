"""planned manifest 与 observed lineage JSONL 文件读取器。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

from pydantic import ValidationError

from .models import ObservedLineageEvent, PlannedLineageArtifact


class PlannedLineageReader:
    """读取并做结构校验的 planned lineage manifest。"""

    async def read(self, path: str | Path) -> PlannedLineageArtifact:
        return await asyncio.to_thread(self._read_sync, Path(path))

    @staticmethod
    def _read_sync(path: Path) -> PlannedLineageArtifact:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise ValueError(f"Planned lineage file not found: {path}") from exc
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid planned lineage JSON in {path}: {exc}") from exc
        try:
            artifact = PlannedLineageArtifact.model_validate(payload)
        except ValidationError as exc:
            raise ValueError(f"Invalid planned lineage schema in {path}: {exc}") from exc
        _validate_references(artifact)
        return artifact


class ObservedLineageReader:
    """有界读取 observed lineage JSONL。"""

    async def read(
        self, path: str | Path, *, max_events: int = 100_000
    ) -> list[ObservedLineageEvent]:
        return await asyncio.to_thread(self._read_sync, Path(path), max_events)

    @staticmethod
    def _read_sync(path: Path, max_events: int) -> list[ObservedLineageEvent]:
        if max_events <= 0:
            raise ValueError("max_events must be positive")
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except FileNotFoundError as exc:
            raise ValueError(f"Observed lineage file not found: {path}") from exc
        if len(lines) > max_events:
            raise ValueError(f"Observed lineage has {len(lines)} lines; max_events={max_events}")
        events: list[ObservedLineageEvent] = []
        for line_number, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
                events.append(ObservedLineageEvent.model_validate(payload))
            except (json.JSONDecodeError, ValidationError) as exc:
                raise ValueError(
                    f"Invalid observed lineage event at {path}:{line_number}: {exc}"
                ) from exc
        return events


def _validate_references(artifact: PlannedLineageArtifact) -> None:
    datasets = set(artifact.datasets)
    for dataset_id, definition in artifact.datasets.items():
        if definition.canonical_name != dataset_id:
            raise ValueError(
                f"Dataset key {dataset_id!r} does not match canonical_name "
                f"{definition.canonical_name!r}"
            )
    for output, inputs in artifact.edges.items():
        if output not in datasets:
            raise ValueError(f"Unknown planned lineage output: {output}")
        for input_dataset in inputs:
            if input_dataset not in datasets:
                raise ValueError(f"Unknown planned lineage input {input_dataset!r} for {output!r}")
    for gate_id, mapping in artifact.gate_tables.items():
        if mapping.primary not in datasets:
            raise ValueError(f"Unknown primary dataset for Gate {gate_id}: {mapping.primary}")
        for dataset_id in mapping.affected:
            if dataset_id not in datasets:
                raise ValueError(f"Unknown affected dataset for Gate {gate_id}: {dataset_id}")
