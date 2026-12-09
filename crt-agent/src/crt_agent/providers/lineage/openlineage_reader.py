"""读取 CRT 目录中的 OpenLineage RunEvent 和生产者状态。"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from pathlib import Path

from pydantic import ValidationError

from .openlineage_models import (
    ObservedLineageProducerStatus,
    OpenLineageRunEvent,
)


@dataclass(frozen=True)
class OpenLineageEventRecord:
    """一条事件以及它来自哪个原始文件。"""

    event: OpenLineageRunEvent
    source_path: Path


@dataclass(frozen=True)
class OpenLineageReadResult:
    """一次 observed lineage 目录读取结果。"""

    events: tuple[OpenLineageEventRecord, ...]
    statuses: tuple[ObservedLineageProducerStatus, ...]
    files: tuple[Path, ...]


class OpenLineageObservedLineageReader:
    """读取 `openlineage.ndjson` 和 `status.json`。

    输入可以是一个 pipeline 运行目录，也可以是单个 component 目录。
    """

    def __init__(self, *, max_events: int = 100_000) -> None:
        if max_events <= 0:
            raise ValueError("max_events 必须大于 0")
        self._max_events = max_events

    async def read(self, path: str | Path) -> OpenLineageReadResult:
        return await asyncio.to_thread(self._read_sync, Path(path))

    def _read_sync(self, path: Path) -> OpenLineageReadResult:
        if not path.exists():
            raise ValueError(f"observed lineage 路径不存在：{path}")

        files = tuple(sorted(path.rglob("*.ndjson"))) if path.is_dir() else (path,)
        events: list[OpenLineageEventRecord] = []
        for file_path in files:
            for line_number, line in enumerate(
                file_path.read_text(encoding="utf-8").splitlines(),
                start=1,
            ):
                if not line.strip():
                    continue
                if len(events) >= self._max_events:
                    raise ValueError(f"observed lineage 事件数超过限制 {self._max_events}")
                try:
                    payload = json.loads(line)
                    event = OpenLineageRunEvent.model_validate(payload)
                except (json.JSONDecodeError, ValidationError) as exc:
                    raise ValueError(
                        f"OpenLineage 事件格式错误 {file_path}:{line_number}: {exc}"
                    ) from exc
                events.append(
                    OpenLineageEventRecord(
                        event=event,
                        source_path=file_path,
                    )
                )

        status_files = (
            tuple(sorted(path.rglob("status.json")))
            if path.is_dir()
            else tuple(path.parent.glob("status.json"))
        )
        statuses: list[ObservedLineageProducerStatus] = []
        for status_file in status_files:
            try:
                statuses.append(
                    ObservedLineageProducerStatus.model_validate_json(
                        status_file.read_text(encoding="utf-8")
                    )
                )
            except (OSError, ValidationError) as exc:
                raise ValueError(
                    f"observed lineage 状态文件存在错误如 {status_file}: {exc}"
                ) from exc

        return OpenLineageReadResult(
            events=tuple(events),
            statuses=tuple(statuses),
            files=files,
        )
