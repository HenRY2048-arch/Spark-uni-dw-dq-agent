from __future__ import annotations

import json
from datetime import date
from typing import Any

import pytest

from crt_agent.analysis import ClaimGenerationError, ClaimGenerator
from crt_agent.contracts.models import AgentCase, Fact, FactSheet, SemanticContext, SkillSelection
from crt_agent.evidence.models import (
    EvidenceAuthority,
    EvidenceBundle,
    EvidenceItem,
    EvidenceScope,
    EvidenceType,
)
from crt_agent.facts.semantic import SemanticContextBuildResult
from crt_agent.llm.base import ToolDefinition


class FakeLLM:
    def __init__(self, responses: list[str]) -> None:
        self.responses = responses
        self.calls = 0
        self.user_prompts: list[str] = []
        self.json_modes: list[bool] = []

    @property
    def model(self) -> str:
        return "fake"

    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
        *,
        json_mode: bool = False,
    ) -> tuple[str, int, int]:
        response = self.responses[self.calls]
        self.calls += 1
        self.user_prompts.append(user)
        self.json_modes.append(json_mode)
        return response, len(system) + len(user), len(response)


class FakeToolLLM(FakeLLM):
    async def complete_with_tools(
        self,
        system: str,
        user: str,
        tools: object,
        execute_tool: object,
        max_tokens: int = 1024,
    ) -> tuple[str, int, int]:
        _ = (system, tools, max_tokens)
        result = await execute_tool(  # type: ignore[operator]
            "search_history_cases",
            {"query": "跨会话 enter", "max_cases": 1},
        )
        assert result["cases"][0]["history_case_id"] == "history-1"
        return (
            json.dumps(
                {
                    "claims": [
                        {
                            "kind": "hypothesis",
                            "statement": "可能是 session 键错配",
                            "evidence_refs": ["ev-gate"],
                            "fact_ids": ["fact-1"],
                        }
                    ],
                    "recommendations": [],
                },
                ensure_ascii=False,
            ),
            len(user),
            10,
        )


class FakeHistoryTool:
    definition = ToolDefinition(
        name="search_history_cases",
        description="search history",
        parameters={"type": "object"},
    )

    def search(self, *_: object, **__: object) -> dict[str, object]:
        return {"cases": [{"history_case_id": "history-1"}]}


async def test_claim_generator_returns_structured_claims() -> None:
    llm = FakeLLM(
        [
            json.dumps(
                {
                    "claims": [
                        {
                            "kind": "hypothesis",
                            "statement": "可能是输入缺失",
                            "evidence_refs": ["ev-gate"],
                            "fact_ids": ["fact-1"],
                            "limitations": ["尚未检查样本"],
                            "confidence": 0.6,
                        }
                    ]
                },
                ensure_ascii=False,
            )
        ]
    )

    result = await _generate(llm)

    assert len(result.claims) == 1
    assert result.claims[0].kind == "hypothesis"
    assert result.claims[0].evidence_refs == ("ev-gate",)
    assert result.recommendations == ()
    context = json.loads(llm.user_prompts[0])
    contract = context["response_contract"]
    assert contract["top_level_fields"] == ["claims", "recommendations"]
    assert contract["allowed_claim_kinds"] == ["hypothesis", "assessment"]
    assert "check_type" in contract["recommendation_fields"]
    assert contract["example"]["claims"][0]["kind"] == "hypothesis"
    assert "statement" not in contract["example"]["recommendations"][0]
    assert llm.json_modes == [True]
    assert context["glossary"]["未配对消费记录"].startswith("用户离开内容时")


async def test_claim_generator_retries_invalid_json_once() -> None:
    valid = json.dumps(
        {"claims": [{"kind": "assessment", "statement": "证据不足", "evidence_refs": ["ev-gate"]}]},
        ensure_ascii=False,
    )
    llm = FakeLLM(["not json", valid])

    result = await _generate(llm)

    assert llm.calls == 2
    assert result.claims[0].kind == "assessment"


async def test_claim_generator_parses_read_only_recommendations() -> None:
    response = json.dumps(
        {
            "claims": [
                {
                    "kind": "hypothesis",
                    "statement": "可能是输入缺失",
                    "evidence_refs": ["ev-gate"],
                }
            ],
            "recommendations": [
                {
                    "check_type": "inspect_record",
                    "target": {"gate_ids": ["IV-1-03"]},
                    "rationale": "核对 orphan leave 的会话键分布",
                    "evidence_refs": ["ev-gate"],
                    "fact_ids": ["fact-1"],
                }
            ],
        },
        ensure_ascii=False,
    )

    result = await _generate(FakeLLM([response]))

    assert len(result.recommendations) == 1
    recommendation = result.recommendations[0]
    assert recommendation.check_type == "inspect_record"
    assert recommendation.target.gate_ids == ("IV-1-03",)
    assert recommendation.rationale == "核对 orphan leave 的会话键分布"
    assert recommendation.evidence_refs == ("ev-gate",)
    assert recommendation.statement.startswith("只读抽查明细记录")


async def test_claim_generator_retries_invalid_check_type() -> None:
    invalid = json.dumps(
        {
            "claims": [
                {
                    "kind": "assessment",
                    "statement": "证据不足以确认根因",
                    "evidence_refs": ["ev-gate"],
                }
            ],
            "recommendations": [
                {
                    "check_type": "rerun_gate",
                    "target": {"gate_ids": ["IV-1-03"]},
                    "rationale": "重新运行门禁",
                    "evidence_refs": ["ev-gate"],
                }
            ],
        },
        ensure_ascii=False,
    )
    valid = json.dumps(
        {
            "claims": [
                {
                    "kind": "assessment",
                    "statement": "证据不足以确认根因",
                    "evidence_refs": ["ev-gate"],
                }
            ],
            "recommendations": [
                {
                    "check_type": "inspect_record",
                    "target": {"gate_ids": ["IV-1-03"]},
                    "rationale": "核对孤儿消费记录",
                    "evidence_refs": ["ev-gate"],
                }
            ],
        },
        ensure_ascii=False,
    )
    llm = FakeLLM([invalid, valid])

    result = await _generate(llm)

    assert llm.calls == 2
    assert "check_type" in llm.user_prompts[1]
    assert result.recommendations[0].check_type == "inspect_record"


async def test_claim_generator_raises_after_invalid_attempts() -> None:
    llm = FakeLLM(["not json", "still not json"])

    with pytest.raises(ClaimGenerationError):
        await _generate(llm)


async def test_claim_generator_tracks_history_tool_usage() -> None:
    llm = FakeToolLLM([])
    item = _evidence_item()
    fact = _gate_fact(item)
    generator = ClaimGenerator(
        llm,  # type: ignore[arg-type]
        history_tool=FakeHistoryTool(),  # type: ignore[arg-type]
    )

    result = await generator.generate(
        case=_case(),
        bundle=EvidenceBundle(
            bundle_id="bundle-0123456789abcdef01234567",
            case_id="case-1",
            collection_id="collection-1",
            status="complete",
            items=(item,),
            coverage=(),
            issues=(),
        ),
        fact_sheet=FactSheet(confirmed_facts=(fact,), evidence_refs=(item.evidence_id,)),
        semantic=SemanticContextBuildResult(context=SemanticContext()),
        skill_selection=SkillSelection(selected_skill_ids=("skill-1",)),
        run_id="run-1",
    )

    assert result.history_case_ids == ("history-1",)


async def _generate(llm: FakeLLM) -> Any:
    item = _evidence_item()
    fact = _gate_fact(item)
    generator = ClaimGenerator(llm)  # type: ignore[arg-type]
    return await generator.generate(
        case=_case(),
        bundle=EvidenceBundle(
            bundle_id="bundle-0123456789abcdef01234567",
            case_id="case-1",
            collection_id="collection-1",
            status="complete",
            items=(item,),
            coverage=(),
            issues=(),
        ),
        fact_sheet=FactSheet(confirmed_facts=(fact,), evidence_refs=(item.evidence_id,)),
        semantic=SemanticContextBuildResult(context=SemanticContext()),
        skill_selection=SkillSelection(selected_skill_ids=("skill-1",)),
    )


def _evidence_item() -> EvidenceItem:
    return EvidenceItem.build(
        evidence_type=EvidenceType.GATE,
        subtype="finding",
        authority=EvidenceAuthority.GATE_AUTHORITATIVE,
        source_system="crt-gate",
        source_key="gate-1:IV-1-03",
        summary="IV-1-03 blocked",
        payload={},
        scope=EvidenceScope(case_id="case-1", dt="2026-11-20"),
    )


def _gate_fact(item: EvidenceItem) -> Fact:
    return Fact(
        fact_id="fact-1",
        fact_type="gate_status",
        statement="IV-1-03 blocked",
        evidence_refs=(item.evidence_id,),
        gate_ids=("IV-1-03",),
    )


def _case() -> AgentCase:
    return AgentCase(
        case_id="case-1",
        trigger_type="gate_run",
        target_dt=date(2026, 11, 20),
        gate_run_id="gate-1",
    )
