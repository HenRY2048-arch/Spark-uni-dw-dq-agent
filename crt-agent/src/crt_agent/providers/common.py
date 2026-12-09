"""多个 Provider 都会用到的读取、比较和问题记录函数。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Iterable
from typing import Literal, TypeVar

from pydantic import BaseModel, Field

IssueSeverity = Literal["warning", "error"]
IntegrityStatus = Literal["complete", "partial", "invalid", "not_found"]

_T = TypeVar("_T")


class EvidenceIssue(BaseModel):
    """记录一份证据在读取、比较或拼合时出了什么问题。"""

    code: str
    message: str
    severity: IssueSeverity
    source: str
    gate_id: str | None = None


class IntegrityAssessment(BaseModel):
    """说明这次收集到的证据是完整、部分、无效还是没有找到。"""

    status: IntegrityStatus
    reasons: list[str] = Field(default_factory=list)


async def capture_source(
    source: str,
    awaitable: Awaitable[_T],
    *,
    required: bool,
) -> tuple[_T | None, EvidenceIssue | None]:
    """读取一个来源；失败时返回 issue，而不是直接中断整个流程。"""
    try:
        return await awaitable, None
    except Exception as exc:
        code = "SOURCE_NOT_FOUND" if _looks_not_found(exc) else "SOURCE_READ_FAILED"
        return None, EvidenceIssue(
            code=code,
            message=f"{source} 读取失败：{exc}",
            severity="error" if required else "warning",
            source=source,
        )


async def capture_sources(
    sources: dict[str, Awaitable[object]],
    *,
    required: set[str] | None = None,
) -> tuple[dict[str, object | None], list[EvidenceIssue]]:
    """同时读取多个来源，成功的保留数据，失败的记录问题。"""
    required_sources = required or set()
    names = list(sources)
    outcomes = await asyncio.gather(
        *(capture_source(name, sources[name], required=name in required_sources) for name in names)
    )
    values: dict[str, object | None] = {}
    issues: list[EvidenceIssue] = []
    for name, (value, issue) in zip(names, outcomes, strict=True):
        values[name] = value
        if issue is not None:
            issues.append(issue)
    return values, issues


def issue_error(
    code: str,
    source: str,
    message: str,
    gate_id: str | None = None,
) -> EvidenceIssue:
    """创建一条会导致证据无效的错误。"""
    return EvidenceIssue(
        code=code,
        message=message,
        severity="error",
        source=source,
        gate_id=gate_id,
    )


def issue_warning(
    code: str,
    source: str,
    message: str,
    gate_id: str | None = None,
) -> EvidenceIssue:
    """创建一条只降低完整性、但不完全中断的问题。"""
    return EvidenceIssue(
        code=code,
        message=message,
        severity="warning",
        source=source,
        gate_id=gate_id,
    )


def compare_field(
    field_name: str,
    expected: object,
    actual_values: Iterable[object],
    *,
    source: str,
    ignore_empty: bool = False,
) -> list[EvidenceIssue]:
    """检查一组实际值是否都等于期望值。"""
    actual = set(actual_values)
    if not actual and ignore_empty:
        return []
    if actual == {expected}:
        return []
    return [
        issue_error(
            code=f"{field_name.upper()}_MISMATCH",
            source=source,
            message=f"{field_name} expected={expected!r}，actual={sorted(actual, key=str)}",
        )
    ]


def compare_sets(
    name: str,
    expected: set[str],
    actual: set[str],
    *,
    source: str,
    missing_code: str,
    extra_code: str,
) -> list[EvidenceIssue]:
    """找出两个集合中缺少和多出来的值。"""
    issues: list[EvidenceIssue] = []
    for value in sorted(expected - actual):
        issues.append(
            issue_warning(
                code=missing_code,
                source=source,
                message=f"{name} 缺少：{value}",
                gate_id=value if name == "Gate ID" else None,
            )
        )
    for value in sorted(actual - expected):
        issues.append(
            issue_warning(
                code=extra_code,
                source=source,
                message=f"{name} 多出：{value}",
                gate_id=value if name == "Gate ID" else None,
            )
        )
    return issues


def assess_integrity(
    *,
    primary_available: bool,
    issues: list[EvidenceIssue],
) -> IntegrityAssessment:
    """根据主数据是否存在以及问题严重度，给出完整性状态。"""
    reasons = [issue.message for issue in issues]
    if not primary_available:
        status: IntegrityStatus = (
            "not_found" if any(issue.code == "SOURCE_NOT_FOUND" for issue in issues) else "invalid"
        )
        return IntegrityAssessment(status=status, reasons=reasons)
    if any(issue.severity == "error" for issue in issues):
        return IntegrityAssessment(status="invalid", reasons=reasons)
    if issues:
        return IntegrityAssessment(status="partial", reasons=reasons)
    return IntegrityAssessment(status="complete", reasons=[])


def _looks_not_found(exc: Exception) -> bool:
    """检查异常信息中是否包含表示异常的提示。"""
    text = f"{type(exc).__name__} {exc}".lower()
    return any(marker in text for marker in ("404", "nosuchkey", "not found", "no such file"))
