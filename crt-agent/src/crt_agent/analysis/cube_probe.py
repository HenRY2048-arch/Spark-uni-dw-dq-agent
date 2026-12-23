"""LLM generation of bounded Cube Query JSON for one Probe capability."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from crt_agent.contracts.models import AgentCase, FactSheet, SkillSelection
from crt_agent.llm.base import LLMAdapter
from crt_agent.providers.probe.cube_models import CubeQuery, CubeQueryResult
from crt_agent.providers.probe.models import CubeProbeCapability

from .json_output import extract_json_object
from .skill_registry import SkillInfo


class CubeProbeGenerationError(RuntimeError):
    """The model failed to produce a valid Cube Query."""


class CubeProbeMatchResult(BaseModel):
    """Structured semantic assessment of a Cube sample."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    match_level: Literal["high", "medium", "low"]
    matched_aspects: tuple[str, ...] = ()
    mismatched_aspects: tuple[str, ...] = ()
    missing_fields: tuple[str, ...] = ()
    semantic_rationale: str
    safe_to_request_approval: bool


class CubeProbeSampleMatcher:
    """Ask the model whether a schema-valid sample answers the Probe intent."""

    def __init__(self, llm: LLMAdapter, *, max_attempts: int = 2) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts 必须大于等于 1")
        self._llm = llm
        self._max_attempts = max_attempts

    async def assess(
        self,
        *,
        case: AgentCase,
        fact_sheet: FactSheet,
        skill_selection: SkillSelection,
        skills: Iterable[SkillInfo],
        capability: CubeProbeCapability,
        query: CubeQuery,
        result: CubeQueryResult,
        schema_match: Literal["high", "medium", "low"],
        schema_reason: str,
    ) -> CubeProbeMatchResult:
        selected_ids = set(skill_selection.selected_skill_ids)
        context = {
            "case": {
                "target_dt": case.target_dt.isoformat(),
                "gate_run_id": case.gate_run_id,
            },
            "facts": [
                fact.model_dump(mode="json")
                for fact in (*fact_sheet.confirmed_facts, *fact_sheet.conflicts)
            ],
            "missing_evidence": list(fact_sheet.missing_evidence),
            "selected_skills": [
                {
                    "name": skill.name,
                    "description": skill.description,
                    "content": skill.body[:4000],
                }
                for skill in skills
                if skill.name in selected_ids
            ],
            "capability": capability.model_dump(mode="json"),
            "query": query.model_dump(mode="json", exclude_none=True),
            "deterministic_schema_check": {
                "match": schema_match,
                "reason": schema_reason,
            },
            "sample_schema": _sample_schema(result),
            "sample_rows_redacted": _redact_rows(result.rows[:8]),
            "response_contract": _sample_match_response_contract(),
        }
        system = (
            "背景：该样本查询用于判断当前 Probe 是否值得进入人工审批和正式只读查询；"
            "请结合 query、deterministic_schema_check、sample_schema 和 sample_rows_redacted "
            "判断样本是否足以回答当前证据缺口。"
            "你是 Cube Probe 样本语义审查器。"
            "只判断样本字段和内容是否足以回答当前 Probe 意图，不判断根因，不新增事实。"
            "身份类字段已脱敏。"
            "只输出一个 JSON 对象，不得输出 Markdown 代码块、前后说明或推理过程。"
            "顶层字段必须且仅可为：match_level、matched_aspects、"
            "mismatched_aspects、missing_fields、semantic_rationale、"
            "safe_to_request_approval。"
            "match_level 只能是 high、medium 或 low；"
            "matched_aspects、mismatched_aspects、missing_fields 必须是字符串数组，"
            "semantic_rationale 必须是字符串，safe_to_request_approval 必须是布尔值。"
            "low 或无法支持当前证据缺口时必须 safe_to_request_approval=false；"
            "safe_to_request_approval=true 只表示请求人工审批正式查询，"
            "不代表自动执行或已有根因结论。"
            "严格遵循 response_contract.example 的对象形状。"
        )
        user = json.dumps(context, ensure_ascii=False, sort_keys=True)
        last_error: Exception | None = None
        for _ in range(self._max_attempts):
            feedback = "" if last_error is None else f"\n上次输出无效，请修正：{last_error}"
            text, _, _ = await self._llm.complete(
                system,
                user + feedback,
                max_tokens=900,
                json_mode=True,
            )
            try:
                payload = extract_json_object(text)
                assessment = CubeProbeMatchResult.model_validate(payload)
                if assessment.match_level == "low" and assessment.safe_to_request_approval:
                    raise ValueError("low match 不允许 safe_to_request_approval=true")
                return assessment
            except ValueError as exc:
                last_error = exc
        raise CubeProbeGenerationError(
            f"模型在 {self._max_attempts} 次尝试后仍未生成合法语义判断：{last_error}"
        )


def _sample_match_response_contract() -> dict[str, Any]:
    """Return the exact JSON contract expected from the semantic matcher."""

    return {
        "required_top_level_fields": [
            "match_level",
            "matched_aspects",
            "mismatched_aspects",
            "missing_fields",
            "semantic_rationale",
            "safe_to_request_approval",
        ],
        "allowed_match_levels": ["high", "medium", "low"],
        "example": {
            "match_level": "high",
            "matched_aspects": ["orphan event keys", "event timestamp"],
            "mismatched_aspects": [],
            "missing_fields": [],
            "semantic_rationale": "样本字段可以直接支持当前 orphan 配对诊断意图",
            "safe_to_request_approval": True,
        },
    }


class CubeProbeQueryGenerator:
    def __init__(self, llm: LLMAdapter, *, max_attempts: int = 2) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts 必须大于等于 1")
        self._llm = llm
        self._max_attempts = max_attempts

    async def generate(
        self,
        *,
        case: AgentCase,
        fact_sheet: FactSheet,
        skill_selection: SkillSelection,
        skills: Iterable[SkillInfo],
        capability: CubeProbeCapability,
        cube_meta: dict[str, Any],
    ) -> CubeQuery:
        selected_ids = set(skill_selection.selected_skill_ids)
        context = {
            "case": {
                "target_dt": case.target_dt.isoformat(),
                "gate_run_id": case.gate_run_id,
            },
            "facts": [
                fact.model_dump(mode="json")
                for fact in (*fact_sheet.confirmed_facts, *fact_sheet.conflicts)
            ],
            "missing_evidence": list(fact_sheet.missing_evidence),
            "selected_skills": [
                {
                    "name": skill.name,
                    "description": skill.description,
                    "content": skill.body[:4000],
                }
                for skill in skills
                if skill.name in selected_ids
            ],
            "capability": capability.model_dump(mode="json"),
            "cube_meta": cube_meta,
            "response_contract": _query_response_contract(
                capability,
                cube_meta,
                case.target_dt.isoformat(),
            ),
        }
        system = (
            "背景：当前需要生成一条受控只读 Cube Probe 查询，用来补齐 missing_evidence "
            "中的具体证据缺口，而不是直接证明某个根因。"
            "查询应选择回答该缺口所需的最小必要成员和范围，并受 capability、cube_meta "
            "和当前 Case 的 target_dt 约束；只能使用真实存在的成员，"
            "不要为了凑出结果而扩大查询范围或编造成员。"
            "你是 Cube Probe 查询生成器。"
            "只能生成 Cube JSON Query，禁止生成 SQL。"
            "只能引用 capability.cube_names 中的 Cube 和 cube_meta 中存在的成员。"
            "必须使用 Case.target_dt 约束目标日期，limit 必须小于等于 capability.max_sample_rows。"
            "facts 是已确认事实，不能改写。"
            "顶层字段只能是 measures、dimensions、segments、timeDimensions、filters、"
            "order、limit、offset、timezone。"
            "禁止输出 cube、sql、query 或其他包装字段；Cube 名称只能作为 member 前缀，"
            "例如 consume_pairing_orphans.leave_event_id。"
            "严格遵循 response_contract.valid_example 的对象形状。"
            "只输出一个 CubeQuery JSON 对象。"
        )
        user = json.dumps(context, ensure_ascii=False, sort_keys=True)
        last_error: Exception | None = None
        for _ in range(self._max_attempts):
            feedback = "" if last_error is None else f"\n上次输出无效，请修正：{last_error}"
            text, _, _ = await self._llm.complete(
                system,
                user + feedback,
                max_tokens=1200,
                json_mode=True,
            )
            try:
                payload = extract_json_object(text)
                query = CubeQuery.model_validate(payload)
                _validate_capability_query(
                    query,
                    capability,
                    cube_meta,
                    case.target_dt.isoformat(),
                )
                return query
            except ValueError as exc:
                last_error = exc
        raise CubeProbeGenerationError(
            f"模型在 {self._max_attempts} 次尝试后仍未生成合法 Cube Query：{last_error}"
        )


def _query_response_contract(
    capability: CubeProbeCapability,
    cube_meta: dict[str, Any],
    target_dt: str,
) -> dict[str, Any]:
    """Build an explicit, capability-scoped response contract for the model."""

    cube_name = next(iter(capability.cube_names), "cube_name")
    dimensions = _cube_section_members(cube_meta, capability.cube_names, "dimensions")
    measures = _cube_section_members(cube_meta, capability.cube_names, "measures")
    dt_member = next((member for member in dimensions if member.endswith(".dt")), None)
    example_dimensions = [member for member in dimensions if member != dt_member][:5]
    example: dict[str, Any] = {
        "dimensions": example_dimensions,
        "limit": min(20, capability.max_sample_rows),
    }
    if not example_dimensions and measures:
        example["measures"] = measures[:1]
    if dt_member is not None:
        example["filters"] = [
            {
                "member": dt_member,
                "operator": "equals",
                "values": [target_dt],
            }
        ]
    return {
        "allowed_top_level_fields": [
            "measures",
            "dimensions",
            "segments",
            "timeDimensions",
            "filters",
            "order",
            "limit",
            "offset",
            "timezone",
        ],
        "forbidden_top_level_fields": ["cube", "sql", "query"],
        "member_format": f"<cube_name>.<member_name>; available cube names: {sorted(capability.cube_names)}",
        "primary_cube": cube_name,
        "valid_example": example,
    }


def _cube_section_members(
    cube_meta: dict[str, Any],
    cube_names: tuple[str, ...],
    section: str,
) -> list[str]:
    allowed_cubes = set(cube_names)
    members: list[str] = []
    raw_cubes = cube_meta.get("cubes")
    if not isinstance(raw_cubes, list):
        return members
    for cube in raw_cubes:
        if not isinstance(cube, dict) or cube.get("name") not in allowed_cubes:
            continue
        name = cube.get("name")
        raw_members = cube.get(section)
        if not isinstance(name, str) or not isinstance(raw_members, list):
            continue
        for member in raw_members:
            if isinstance(member, dict) and isinstance(member.get("name"), str):
                members.append(_qualified_member(name, member["name"]))
    return members


def _qualified_member(cube_name: str, member_name: str) -> str:
    """Normalize Cube metadata members that may be qualified or unqualified."""

    return member_name if "." in member_name else f"{cube_name}.{member_name}"


def _validate_capability_query(
    query: CubeQuery,
    capability: CubeProbeCapability,
    cube_meta: dict[str, Any],
    target_dt: str,
) -> None:
    allowed_cubes = set(capability.cube_names)
    allowed_members = _allowed_members(cube_meta, allowed_cubes)
    members = {
        *query.measures,
        *query.dimensions,
        *query.segments,
        *(item.dimension for item in query.timeDimensions),
        *(item.member for item in query.filters),
    }
    unauthorized = sorted(
        member for member in members if member.split(".", 1)[0] not in allowed_cubes
    )
    if unauthorized:
        raise ValueError(f"Cube Query 超出 capability 范围：{unauthorized}")
    unknown = sorted(member for member in members if member not in allowed_members)
    if unknown:
        raise ValueError(f"Cube Query 引用了不存在的成员：{unknown}")
    if query.limit > capability.max_sample_rows:
        raise ValueError(
            f"Cube Query limit={query.limit} 超过样本上限 {capability.max_sample_rows}"
        )
    has_dt_filter = any(
        item.member.endswith(".dt") and target_dt in item.values for item in query.filters
    )
    has_dt_range = any(
        item.dimension.endswith(".dt")
        and (
            item.dateRange == target_dt
            or (
                isinstance(item.dateRange, list)
                and len(item.dateRange) == 2
                and item.dateRange[0] == target_dt
            )
        )
        for item in query.timeDimensions
    )
    if not has_dt_filter and not has_dt_range:
        raise ValueError(f"Cube Query 必须约束 target_dt={target_dt}")


def _allowed_members(cube_meta: dict[str, Any], cubes: set[str]) -> set[str]:
    allowed: set[str] = set()
    raw_cubes = cube_meta.get("cubes")
    if not isinstance(raw_cubes, list):
        return allowed
    for cube in raw_cubes:
        if not isinstance(cube, dict) or cube.get("name") not in cubes:
            continue
        name = str(cube["name"])
        for section in ("measures", "dimensions", "segments"):
            members = cube.get(section)
            if not isinstance(members, list):
                continue
            for member in members:
                if isinstance(member, dict) and isinstance(member.get("name"), str):
                    allowed.add(_qualified_member(name, member["name"]))
    return allowed


def _sample_schema(result: CubeQueryResult) -> dict[str, str]:
    dimensions = result.annotation.get("dimensions")
    measures = result.annotation.get("measures")
    schema: dict[str, str] = {}
    for section in (dimensions, measures):
        if not isinstance(section, dict):
            continue
        for member, metadata in section.items():
            if isinstance(metadata, dict) and isinstance(metadata.get("type"), str):
                schema[str(member)] = str(metadata["type"])
    return schema


def _redact_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    redacted: list[dict[str, Any]] = []
    for row in rows:
        redacted.append({key: _redact_value(key, value) for key, value in row.items()})
    return redacted


def _redact_value(key: str, value: Any) -> Any:
    lowered = key.lower()
    if any(marker in lowered for marker in ("user_id", "session_id", "event_id", "item_id")):
        return f"redacted:{hashlib.sha256(str(value).encode()).hexdigest()[:10]}"
    return value
