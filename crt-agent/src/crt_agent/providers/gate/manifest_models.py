"""ops/run_manifest 和 ops/partition_status 中一行数据的 Python 类型。"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from .models import GateStatus


class GateManifestRecord(BaseModel):
    """一条 Gate 运行清单记录。"""

    model_config = ConfigDict(populate_by_name=True, extra="allow")

    run_id: str
    stage: str
    gate_id: str
    gate_class: str = Field(alias="class")
    level: int
    dt: str
    status: GateStatus
    metric_value: float | None = None
    threshold: str
    action_taken: str
    approval: str
    publish_final: bool
    policy_version: str
    contract_hash: str
    input_fingerprint: str
    table: str
    ts: str | None = None
    detail: str = ""


class PartitionStatusRecord(BaseModel):
    """一张表在某一天的可信状态。"""

    model_config = ConfigDict(extra="allow")

    dt: str
    table: str
    status: GateStatus
    limitations: str = ""
    policy_version: str
    contract_hash: str
    input_fingerprint: str
    run_id: str
    publish_final: bool
    updated_at: str | None = None
