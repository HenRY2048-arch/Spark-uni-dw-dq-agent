"""检查权限并执行已登记的 Probe。"""

from __future__ import annotations

from datetime import UTC, datetime

from crt_agent.persistence.object_store import ObjectStore

from .models import ProbeDefinition, ProbeRequest, ProbeResult
from .registry import ProbeRegistry
from .trino import TrinoClient


class ProbeProvider:
    """外部通过 execute() 执行只读 Probe。"""

    def __init__(
        self,
        trino: TrinoClient,
        registry: ProbeRegistry,
        *,
        object_store: ObjectStore | None = None,
    ) -> None:
        self._trino = trino
        self._registry = registry
        self._object_store = object_store

    async def execute(self, request: ProbeRequest) -> ProbeResult:
        """执行唯一公开入口。"""
        definition = self._registry.get(request.probe_id)
        self._authorize(definition, request)
        max_rows = min(
            definition.max_rows,
            request.max_rows or definition.max_rows,
        )
        started_at = datetime.now(UTC)
        query = await self._trino.execute(definition.sql, max_rows=max_rows)
        result = ProbeResult(
            case_id=request.case_id,
            probe_id=request.probe_id,
            gate_id=request.gate_id,
            columns=[column.name for column in query.columns],
            rows=query.as_dicts(),
            stats=query.stats,
            started_at=started_at,
            completed_at=datetime.now(UTC),
        )
        if self._object_store is not None:
            key = f"runs/{request.case_id}/probes/{request.probe_id}/{result.execution_id}.json"
            await self._object_store.put_json(key, result.model_dump(mode="json"))
            result.raw_ref = key
        return result

    @staticmethod
    def _authorize(definition: ProbeDefinition, request: ProbeRequest) -> None:
        if not definition.allowed_gate_ids:
            return
        if request.gate_id is None:
            raise PermissionError(f"Probe {definition.probe_id} 需要 gate_id 才能执行")
        if request.gate_id not in definition.allowed_gate_ids:
            raise PermissionError(f"Probe {definition.probe_id} 不允许用于 Gate {request.gate_id}")
