"""通过 Trino 只读查询客户端读取 Gate ops 数据行。"""

from __future__ import annotations

import re

from crt_agent.providers.probe import TrinoClient

from .manifest_models import GateManifestRecord, PartitionStatusRecord

_RUN_ID = re.compile(r"^gate-[A-Za-z0-9_-]+$")
_DT = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class GateOpsReader:
    """有类型地读取 delta_lake.ops.run_manifest 和 partition_status。"""

    def __init__(self, trino: TrinoClient, *, catalog: str = "delta_lake") -> None:
        self._trino = trino
        self._catalog = catalog

    async def read_manifest(
        self,
        run_id: str,
        *,
        target_dt: str | None = None,
    ) -> list[GateManifestRecord]:
        _validate_run_id(run_id)
        where = [f"run_id = {_literal(run_id)}"]
        if target_dt is not None:
            _validate_dt(target_dt)
            where.append(f"dt = {_literal(target_dt)}")
        sql = (
            f'SELECT run_id, stage, gate_id, "class", level, dt, status, '
            "metric_value, threshold, action_taken, approval, publish_final, "
            'policy_version, contract_hash, input_fingerprint, "table", ts, detail '
            f"FROM {self._catalog}.ops.run_manifest WHERE "
            + " AND ".join(where)
            + " ORDER BY gate_id"
        )
        result = await self._trino.execute(sql)
        return [GateManifestRecord.model_validate(row) for row in result.as_dicts()]

    async def read_partition_status(self, target_dt: str) -> list[PartitionStatusRecord]:
        _validate_dt(target_dt)
        sql = (
            'SELECT dt, "table", status, limitations, policy_version, contract_hash, '
            "input_fingerprint, run_id, publish_final, updated_at "
            f"FROM {self._catalog}.ops.partition_status "
            f'WHERE dt = {_literal(target_dt)} ORDER BY "table"'
        )
        result = await self._trino.execute(sql)
        return [PartitionStatusRecord.model_validate(row) for row in result.as_dicts()]


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _validate_run_id(value: str) -> None:
    if not _RUN_ID.fullmatch(value):
        raise ValueError(f"Invalid Gate run id: {value!r}")


def _validate_dt(value: str) -> None:
    if not _DT.fullmatch(value):
        raise ValueError(f"Invalid target dt: {value!r}")
