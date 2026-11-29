"""从现有湖对象存储读取原始 Gate 报告。"""

from __future__ import annotations

import json
import re

from pydantic import ValidationError

from crt_agent.persistence import ObjectStore

from .models import GateReportArtifact

_RUN_ID = re.compile(r"^gate-[A-Za-z0-9_-]+$")


class GateArtifactReader:
    """定位并解析 ``ops/reports/run_id=.../gate-report.json``。"""

    def __init__(self, object_store: ObjectStore) -> None:
        self._object_store = object_store

    async def read_bytes(self, gate_run_id: str) -> bytes:
        self._validate_run_id(gate_run_id)
        return await self._object_store.get_bytes(self.object_key(gate_run_id))

    async def read_report(self, gate_run_id: str) -> GateReportArtifact:
        raw = await self.read_bytes(gate_run_id)
        return self.parse(raw)

    @staticmethod
    def object_key(gate_run_id: str) -> str:
        GateArtifactReader._validate_run_id(gate_run_id)
        return f"ops/reports/run_id={gate_run_id}/gate-report.json"

    @staticmethod
    def parse(raw: bytes) -> GateReportArtifact:
        try:
            return GateReportArtifact.model_validate_json(raw)
        except ValidationError as exc:
            raise ValueError(f"Invalid Gate report schema: {exc}") from exc
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid Gate report JSON: {exc}") from exc

    @staticmethod
    def _validate_run_id(gate_run_id: str) -> None:
        if not _RUN_ID.fullmatch(gate_run_id):
            raise ValueError(f"Invalid Gate run id: {gate_run_id!r}")
