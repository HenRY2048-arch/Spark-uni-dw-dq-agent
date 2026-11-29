"""受控 Probe 的定义、请求和结果类型。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class ProbeDefinition(BaseModel):
    """预先注册的只读 Probe。"""

    probe_id: str
    description: str
    sql: str
    allowed_gate_ids: list[str] = Field(default_factory=list)
    max_rows: int = 1_000


class ProbeRequest(BaseModel):
    """一次 Probe 执行请求。"""

    case_id: str
    probe_id: str
    gate_id: str | None = None
    max_rows: int | None = None


class ProbeResult(BaseModel):
    """一次受控 Probe 的原始结果。"""

    case_id: str
    probe_id: str
    gate_id: str | None = None
    columns: list[str]
    rows: list[dict[str, Any]]
    stats: dict[str, Any] = Field(default_factory=dict)
    raw_ref: str | None = None
