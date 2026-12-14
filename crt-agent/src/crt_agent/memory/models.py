"""Contracts for structured historical-case memory."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

HistoryResolutionStatus = Literal[
    "candidate",
    "reviewed",
    "root_cause_confirmed",
    "fix_verified",
    "rejected",
    "superseded",
]


class HistorySearchContext(BaseModel):
    """Current-case facts used to keep history retrieval in a compatible scope."""

    model_config = ConfigDict(frozen=True)

    current_case_id: str
    gate_versions: dict[str, str] = Field(default_factory=dict)
    fact_types: tuple[str, ...] = ()
    contract_hash: str | None = None


class HistorySearchQuery(BaseModel):
    """Input accepted by the LLM-facing history search tool."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    query: str = Field(default="", max_length=500)
    gate_ids: tuple[str, ...] = ()
    fact_types: tuple[str, ...] = ()
    max_cases: int = Field(default=3, ge=1, le=3)


class HistoryCaseCard(BaseModel):
    """Compact, evidence-free historical analogy returned to the LLM."""

    model_config = ConfigDict(frozen=True)

    history_case_id: str
    source_case_id: str
    source_run_id: str
    target_dt: str
    resolution_status: HistoryResolutionStatus
    root_cause: str | None = None
    match_reasons: tuple[str, ...] = ()
    important_differences: tuple[str, ...] = ()
    useful_checks: tuple[str, ...] = ()
    eliminated_hypotheses: tuple[str, ...] = ()
    evidence_quality: dict[str, object] = Field(default_factory=dict)
    usable_for_root_cause: bool = False
    usable_for_check_ordering: bool = True
    reviewed_at: str | None = None


class HistoryCaseSummary(BaseModel):
    """Persistent metadata shown by CLI inspection."""

    model_config = ConfigDict(frozen=True)

    history_case_id: str
    source_case_id: str
    source_run_id: str
    target_dt: str
    gate_run_id: str
    resolution_status: HistoryResolutionStatus
    root_cause: str | None = None
    reviewer: str | None = None
    reviewed_at: str | None = None
    human_confirmed: bool = False
    usable_for_root_cause: bool = False
    usable_for_check_ordering: bool = False
    invalidated_at: str | None = None


class HistorySearchUsage(BaseModel):
    """One audited LLM history-tool invocation."""

    model_config = ConfigDict(frozen=True)

    usage_id: int
    using_run_id: str
    query: str
    gate_ids: tuple[str, ...] = ()
    fact_types: tuple[str, ...] = ()
    returned_case_ids: tuple[str, ...] = ()
    returned_count: int
    searched_at: str
