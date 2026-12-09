"""统一提供计划血缘和运行时血缘的读取入口。"""

from __future__ import annotations

from pathlib import Path

from .models import PlannedLineageArtifact
from .openlineage_reader import (
    OpenLineageObservedLineageReader,
    OpenLineageReadResult,
)
from .reader import PlannedLineageReader


class LineageProvider:
    """对外提供两个简单的血缘读取方法。"""

    def __init__(
        self,
        planned_reader: PlannedLineageReader | None = None,
        observed_reader: OpenLineageObservedLineageReader | None = None,
    ) -> None:
        self._planned_reader = planned_reader or PlannedLineageReader()
        self._observed_reader = observed_reader or OpenLineageObservedLineageReader()

    async def read_planned(self, path: str | Path) -> PlannedLineageArtifact:
        return await self._planned_reader.read(path)

    async def read_observed(
        self,
        path: str | Path,
    ) -> OpenLineageReadResult:
        return await self._observed_reader.read(path)
