"""planned 与 observed lineage 数据源的胶水 facade。"""

from __future__ import annotations

from pathlib import Path

from .models import ObservedLineageEvent, PlannedLineageArtifact
from .reader import ObservedLineageReader, PlannedLineageReader


class LineageProvider:
    """planned 与 observed lineage 的轻量读取 facade。"""

    def __init__(
        self,
        planned_reader: PlannedLineageReader | None = None,
        observed_reader: ObservedLineageReader | None = None,
    ) -> None:
        self._planned_reader = planned_reader or PlannedLineageReader()
        self._observed_reader = observed_reader or ObservedLineageReader()

    async def read_planned(self, path: str | Path) -> PlannedLineageArtifact:
        return await self._planned_reader.read(path)

    async def read_observed(
        self,
        path: str | Path,
        *,
        max_events: int = 100_000,
    ) -> list[ObservedLineageEvent]:
        return await self._observed_reader.read(path, max_events=max_events)
