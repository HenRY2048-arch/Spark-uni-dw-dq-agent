"""LLM-facing read-only tool for searching historical CRT cases."""

from __future__ import annotations

from typing import Any

from crt_agent.contracts.models import AgentCase, FactSheet
from crt_agent.llm.base import ToolDefinition

from .models import HistorySearchContext, HistorySearchQuery
from .store import HistoryMemoryStore

HISTORY_TOOL_NAME = "search_history_cases"


class HistoryMemoryTool:
    """Tool adapter that keeps history outside the current Evidence and Fact layers."""

    definition = ToolDefinition(
        name=HISTORY_TOOL_NAME,
        description=(
            "Search previously reviewed warehouse diagnostic cases when the current facts leave "
            "multiple plausible explanations or when prior diagnostic checks could avoid "
            "repeating dead ends. Returned cases are analogies, not current evidence or facts. "
            "Never cite history case IDs as evidence_refs or fact_ids."
        ),
        parameters={
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Short natural-language diagnostic intent.",
                    "maxLength": 500,
                },
                "gate_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional subset of current Gate IDs.",
                },
                "fact_types": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional current Fact types relevant to the search.",
                },
                "max_cases": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 3,
                    "default": 3,
                },
            },
            "additionalProperties": False,
        },
    )

    def __init__(self, store: HistoryMemoryStore) -> None:
        self._store = store

    def search(
        self,
        arguments: dict[str, Any],
        *,
        case: AgentCase,
        fact_sheet: FactSheet,
        contract_hash: str | None,
        using_run_id: str,
    ) -> dict[str, Any]:
        query = HistorySearchQuery.model_validate(arguments)
        gate_versions: dict[str, str] = {}
        for fact in (*fact_sheet.confirmed_facts, *fact_sheet.conflicts):
            if fact.fact_type != "gate_status":
                continue
            version = fact.payload.get("policy_version")
            if not isinstance(version, str) or not version:
                continue
            for gate_id in fact.gate_ids:
                gate_versions[gate_id] = version
        context = HistorySearchContext(
            current_case_id=case.case_id,
            gate_versions=gate_versions,
            fact_types=tuple(
                sorted(
                    {
                        fact.fact_type
                        for fact in (*fact_sheet.confirmed_facts, *fact_sheet.conflicts)
                    }
                )
            ),
            contract_hash=contract_hash,
        )
        cards = self._store.search(
            query,
            context=context,
            using_run_id=using_run_id,
        )
        return {
            "cases": [card.model_dump(mode="json") for card in cards],
            "usage_rule": (
                "Historical cases are analogies only. Current evidence and facts always "
                "override them. Do not cite history IDs as evidence or fact IDs."
            ),
        }
