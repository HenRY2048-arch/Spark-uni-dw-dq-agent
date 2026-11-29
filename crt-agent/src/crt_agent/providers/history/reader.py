"""有界读取历史 Markdown/JSON 文档。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class HistoryDocument:
    """一份读取后的历史 Markdown/JSON 文档。"""

    path: Path
    suffix: str
    modified_at: float
    content: str


class HistoryFileReader:
    """有大小上限的历史文档文件读取器。"""

    def __init__(self, *, max_bytes: int = 1_000_000) -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self._max_bytes = max_bytes

    async def read(self, path: str | Path) -> HistoryDocument:
        return await asyncio.to_thread(self._read_sync, Path(path))

    def _read_sync(self, path: Path) -> HistoryDocument:
        if path.suffix.lower() not in {".md", ".json"}:
            raise ValueError(f"Unsupported history document: {path}")
        try:
            stat = path.stat()
            if stat.st_size > self._max_bytes:
                raise ValueError(f"History document exceeds {self._max_bytes} bytes: {path}")
            content = path.read_text(encoding="utf-8")
        except FileNotFoundError as exc:
            raise ValueError(f"History document not found: {path}") from exc
        return HistoryDocument(
            path=path.resolve(),
            suffix=path.suffix.lower(),
            modified_at=stat.st_mtime,
            content=content,
        )
