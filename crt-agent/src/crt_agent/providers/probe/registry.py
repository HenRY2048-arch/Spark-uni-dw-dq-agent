"""预注册 Probe 的内存注册表。"""

from __future__ import annotations

from .models import ProbeDefinition


class ProbeRegistry:
    """只允许注册过的 Probe 被执行。"""

    def __init__(self, definitions: list[ProbeDefinition]) -> None:
        self._definitions = {item.probe_id: item for item in definitions}
        if len(self._definitions) != len(definitions):
            raise ValueError("Probe ID 重复")

    def get(self, probe_id: str) -> ProbeDefinition:
        try:
            return self._definitions[probe_id]
        except KeyError as exc:
            raise KeyError(f"未知 Probe：{probe_id}") from exc
