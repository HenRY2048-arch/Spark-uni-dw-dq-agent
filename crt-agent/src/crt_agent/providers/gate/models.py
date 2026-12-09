"""对应 Gate 写出的 gate-report.json 的 Python 类型。"""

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
    """Gate JSON 中的一条规则结果。"""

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
    """一整份 Gate JSON 报告。"""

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
