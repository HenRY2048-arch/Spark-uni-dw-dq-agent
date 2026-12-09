"""Cube JSON Query 契约的本地最小类型。"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_MEMBER_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$"

CubeFilterOperator = Literal[
    "equals",
    "notEquals",
    "contains",
    "notContains",
    "gt",
    "gte",
    "lt",
    "lte",
    "set",
    "notSet",
    "inDateRange",
    "notInDateRange",
    "beforeDate",
    "afterDate",
]


class CubeFilter(BaseModel):
    model_config = ConfigDict(extra="forbid")

    member: str = Field(pattern=_MEMBER_PATTERN)
    operator: CubeFilterOperator
    values: list[str] = Field(default_factory=list)


class CubeTimeDimension(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dimension: str = Field(pattern=_MEMBER_PATTERN)
    granularity: str | None = None
    dateRange: list[str] | str | None = None


class CubeQuery(BaseModel):
    """Cube semantic query; never contains physical SQL."""

    model_config = ConfigDict(extra="forbid")

    measures: list[str] = Field(default_factory=list)
    dimensions: list[str] = Field(default_factory=list)
    segments: list[str] = Field(default_factory=list)
    timeDimensions: list[CubeTimeDimension] = Field(default_factory=list)
    filters: list[CubeFilter] = Field(default_factory=list)
    order: list[list[str]] = Field(default_factory=list)
    limit: int = Field(default=100, ge=1)
    offset: int | None = Field(default=None, ge=0)
    timezone: str = "Asia/Shanghai"

    @field_validator("measures", "dimensions", "segments")
    @classmethod
    def validate_members(cls, values: list[str]) -> list[str]:
        for value in values:
            if not value or "." not in value:
                raise ValueError(f"非法 Cube member：{value!r}")
        return values

    @model_validator(mode="after")
    def require_query_target(self) -> CubeQuery:
        if not self.measures and not self.dimensions and not self.timeDimensions:
            raise ValueError("Cube Query 至少需要一个 measure、dimension 或 timeDimension")
        return self


class CubeQueryResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    rows: list[dict[str, Any]]
    annotation: dict[str, Any] = Field(default_factory=dict)
    query: CubeQuery
    raw_ref: str | None = None
