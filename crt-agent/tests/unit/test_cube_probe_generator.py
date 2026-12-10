from __future__ import annotations

import json
from datetime import date

import pytest

from crt_agent.analysis import (
    CubeProbeGenerationError,
    CubeProbeQueryGenerator,
    CubeProbeSampleMatcher,
)
from crt_agent.contracts.models import AgentCase, FactSheet, SkillSelection
from crt_agent.providers.probe import CubeProbeCapability, CubeQuery, CubeQueryResult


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


async def test_cube_probe_generator_returns_capability_query() -> None:
    response = json.dumps(
        {
            "dimensions": [
                "consume_pairing_orphans.leave_event_id",
                "consume_pairing_orphans.session_id",
                "consume_pairing_orphans.item_id",
            ],
            "filters": [
                {
                    "member": "consume_pairing_orphans.dt",
                    "operator": "equals",
                    "values": ["2026-12-09"],
                }
            ],
            "limit": 10,
        }
    )

    llm = FakeLLM([response])
    query = await _generate(llm)

    assert query.limit == 10
    assert query.filters[0].member.endswith(".dt")
    context = json.loads(llm.user_prompts[0])
    contract = context["response_contract"]
    assert contract["primary_cube"] == "consume_pairing_orphans"
    assert "cube" in contract["forbidden_top_level_fields"]
    assert contract["valid_example"]["filters"][0]["member"] == "consume_pairing_orphans.dt"
    assert contract["valid_example"]["filters"][0]["values"] == ["2026-12-09"]
    assert contract["valid_example"]["dimensions"]
    assert llm.json_modes == [True]


async def test_cube_probe_generator_rejects_out_of_capability_member() -> None:
    response = json.dumps(
        {
            "dimensions": ["ods_events.event_id"],
            "limit": 10,
        }
    )

    with pytest.raises(CubeProbeGenerationError, match="超出 capability"):
        await _generate(FakeLLM([response, response]))


async def test_cube_sample_matcher_returns_structured_semantic_assessment() -> None:
    llm = FakeLLM(
        [
            json.dumps(
                {
                    "match_level": "high",
                    "matched_aspects": ["orphan keys", "event time"],
                    "mismatched_aspects": [],
                    "missing_fields": [],
                    "semantic_rationale": "样本能够支持 orphan 键分布与时间检查",
                    "safe_to_request_approval": True,
                }
            )
        ]
    )
    matcher = CubeProbeSampleMatcher(llm)  # type: ignore[arg-type]
    result = await matcher.assess(
        case=_case(),
        fact_sheet=FactSheet(),
        skill_selection=SkillSelection(selected_skill_ids=("diagnose-consume-pairing",)),
        skills=(),
        capability=_capability(),
        query=CubeQuery(dimensions=["consume_pairing_orphans.leave_event_id"]),
        result=CubeQueryResult(
            rows=[
                {
                    "consume_pairing_orphans.leave_event_id": "leave-1",
                    "consume_pairing_orphans.user_id": "100001",
                }
            ],
            query=CubeQuery(dimensions=["consume_pairing_orphans.leave_event_id"]),
        ),
        schema_match="high",
        schema_reason="all fields present",
    )

    assert result.match_level == "high"
    assert result.safe_to_request_approval
    assert "redacted:" in llm.user_prompts[0]
    assert "leave-1" not in llm.user_prompts[0]
    context = json.loads(llm.user_prompts[0])
    contract = context["response_contract"]
    assert contract["allowed_match_levels"] == ["high", "medium", "low"]
    assert contract["example"]["safe_to_request_approval"] is True
    assert "match_level" in contract["required_top_level_fields"]


async def test_cube_sample_matcher_rejects_low_match_that_requests_approval() -> None:
    invalid = {
        "match_level": "low",
        "matched_aspects": [],
        "mismatched_aspects": ["unrelated fields"],
        "missing_fields": ["session_id"],
        "semantic_rationale": "无法回答当前问题",
        "safe_to_request_approval": True,
    }
    matcher = CubeProbeSampleMatcher(
        FakeLLM([json.dumps(invalid), json.dumps(invalid)])  # type: ignore[arg-type]
    )

    with pytest.raises(CubeProbeGenerationError, match="仍未生成合法语义判断"):
        await matcher.assess(
            case=_case(),
            fact_sheet=FactSheet(),
            skill_selection=SkillSelection(selected_skill_ids=("skill-1",)),
            skills=(),
            capability=_capability(),
            query=CubeQuery(dimensions=["consume_pairing_orphans.leave_event_id"]),
            result=CubeQueryResult(
                rows=[],
                query=CubeQuery(dimensions=["consume_pairing_orphans.leave_event_id"]),
            ),
            schema_match="medium",
            schema_reason="empty sample",
        )


async def _generate(llm: FakeLLM):
    generator = CubeProbeQueryGenerator(llm)  # type: ignore[arg-type]
    return await generator.generate(
        case=AgentCase(
            case_id="case-1",
            trigger_type="gate_run",
            target_dt=date(2026, 12, 9),
            gate_run_id="gate-1",
        ),
        fact_sheet=FactSheet(),
        skill_selection=SkillSelection(selected_skill_ids=("diagnose-consume-pairing",)),
        skills=(),
        capability=_capability(),
        cube_meta={
            "cubes": [
                {
                    "name": "consume_pairing_orphans",
                    "measures": [{"name": "consume_pairing_orphans.orphan_leave_count"}],
                    "dimensions": [
                        {"name": "consume_pairing_orphans.leave_event_id"},
                        {"name": "consume_pairing_orphans.session_id"},
                        {"name": "consume_pairing_orphans.item_id"},
                        {"name": "consume_pairing_orphans.dt"},
                    ],
                    "segments": [],
                },
                {
                    "name": "ods_events",
                    "dimensions": [{"name": "event_id"}],
                },
            ]
        },
    )


def _capability() -> CubeProbeCapability:
    return CubeProbeCapability(
        capability_id="cube.consume_pairing_orphans",
        description="orphan sample",
        cube_names=("consume_pairing_orphans",),
        max_sample_rows=20,
    )


def _case() -> AgentCase:
    return AgentCase(
        case_id="case-1",
        trigger_type="gate_run",
        target_dt=date(2026, 12, 9),
        gate_run_id="gate-1",
    )
