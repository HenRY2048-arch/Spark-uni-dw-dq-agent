"""Gate 说明和指标定义的数据结构。"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class GateSemanticSpec(BaseModel):
    """某条 Gate 的用途、算法、限制和允许检查。"""

    model_config = ConfigDict(extra="allow")

    gate_id: str
    version: str
    meaning: str
    algorithm: str
    status_semantics: dict[str, str] = {}
    known_limitations: list[str] = []
    required_evidence: list[str] = []
    allowed_probe_ids: list[str] = []
    forbidden_inferences: list[str] = []


class MetricDefinitionRecord(BaseModel):
    """指标字典中的一条指标说明。"""

    model_config = ConfigDict(extra="allow")

    metric_id: str
    name: str
    definition: str
    numerator: str
    denominator: str
    grain: str
    dims: str
    tier: int
    source_fields: str
    recomputable: bool
    truth_source: str
    nature: str
    limitations: str
    query_table: str
    query_mode: str
    read_only: bool
    contract_version: str
