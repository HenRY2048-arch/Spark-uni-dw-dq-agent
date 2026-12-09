"""读取生成器每次运行留下的 JSON 清单。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any


class GeneratorManifestReader:
    """读取清单文件，但不判断其中的字段是否正常。"""

    async def read(self, path: str | Path) -> dict[str, Any]:
        return await asyncio.to_thread(self._read_sync, Path(path))

    @staticmethod
    def _read_sync(path: Path) -> dict[str, Any]:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise ValueError(f"Generator manifest not found: {path}") from exc
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid generator manifest JSON in {path}: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError("Generator manifest root must be a JSON object")
        return payload
