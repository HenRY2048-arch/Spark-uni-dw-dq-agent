"""保存允许执行的 Probe。"""

from __future__ import annotations

from .models import ProbeDefinition


class ProbeRegistry:
    """按 probe_id 找到已登记的查询，未登记的不允许执行。"""

    def __init__(self, definitions: list[ProbeDefinition]) -> None:
        self._definitions = {item.probe_id: item for item in definitions}
        if len(self._definitions) != len(definitions):
            raise ValueError("Probe ID 重复")

    def get(self, probe_id: str) -> ProbeDefinition:
        try:
            return self._definitions[probe_id]
        except KeyError as exc:
            raise KeyError(f"未知 Probe：{probe_id}") from exc
