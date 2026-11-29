"""GateArtifacts.scala 输出 Gate JSON 的类型化表示。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

GateStatus = Literal[
    "pass",
    "pass_with_limitations",
    "needs_confirmation",
    "blocked",
]


class GateItemArtifact(BaseModel):
    """与 GateArtifacts 输出逐字段对应的单条 Gate 记录。"""

    model_config = ConfigDict(populate_by_name=True, extra="allow")

    id: str
    gate_class: str = Field(alias="class")
    level: int
    table: str
    status: GateStatus
    metric_value: float | None = None
    threshold: str
    action: str
    approval: str = "safe_auto"
    detail: str = ""


class GateReportArtifact(BaseModel):
    """Provider 内部使用的 gate-report.json 类型镜像。"""

    model_config = ConfigDict(extra="allow")

    run_id: str
    generated_at: str
    policy_version: str
    contract_hash: str
    input_fingerprint: str
    overall: GateStatus
    gates: list[GateItemArtifact]
    limitations: list[str] = Field(default_factory=list)
    approvals_required: list[str] = Field(default_factory=list)
