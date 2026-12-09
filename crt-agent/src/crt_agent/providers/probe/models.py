"""Probe 的定义、执行请求和返回结果。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field


class ProbeDefinition(BaseModel):
    """一条已经写好并登记过的只读查询。"""

    probe_id: str
    description: str
    sql: str
    allowed_gate_ids: list[str] = Field(default_factory=list)
    max_rows: int = 1_000


class CubeProbeCapability(BaseModel):
    """A governed Cube Query capability exposed to the analysis layer."""

    capability_id: str
    description: str
    cube_names: tuple[str, ...]
    max_sample_rows: int = 20
    max_final_rows: int = 500


class ProbeRequest(BaseModel):
    """说明这次要执行哪个 Probe。"""

    case_id: str
    probe_id: str
    gate_id: str | None = None
    max_rows: int | None = None


class ProbeResult(BaseModel):
    """Probe 执行后得到的列和原始行。"""

    case_id: str
    execution_id: str = Field(default_factory=lambda: f"probe-{uuid.uuid4().hex[:16]}")
    probe_id: str
    gate_id: str | None = None
    columns: list[str]
    rows: list[dict[str, Any]]
    stats: dict[str, Any] = Field(default_factory=dict)
    raw_ref: str | None = None
    started_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    completed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
