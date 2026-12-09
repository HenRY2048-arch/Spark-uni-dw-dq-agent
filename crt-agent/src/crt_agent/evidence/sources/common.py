"""六类 Provider 适配时共用的小工具。"""

from __future__ import annotations

from datetime import UTC, datetime

from crt_agent.providers.common import EvidenceIssue

from ..models import (
    CollectionIssue,
    EvidenceCollectionRequest,
    EvidenceScope,
    EvidenceType,
    IssueSeverity,
    QualityWindow,
)


def collection_issue(
    code: str,
    source: str,
    message: str,
    evidence_type: EvidenceType,
    *,
    severity: IssueSeverity = IssueSeverity.WARNING,
    item_id: str | None = None,
) -> CollectionIssue:
    """创建采集层问题。"""

    return CollectionIssue(
        code=code,
        message=message,
        severity=severity,
        source=source,
        evidence_type=evidence_type,
        item_id=item_id,
    )


def from_provider_issue(
    issue: EvidenceIssue,
    evidence_type: EvidenceType,
    *,
    item_id: str | None = None,
) -> CollectionIssue:
    """把 Provider 通用问题转换成证据采集问题。"""

    return CollectionIssue(
        code=issue.code,
        message=issue.message,
        severity=IssueSeverity(issue.severity),
        source=issue.source,
        evidence_type=evidence_type,
        item_id=item_id,
    )


def scope_for(
    request: EvidenceCollectionRequest,
    *,
    run_ids: dict[str, str] | None = None,
    dataset_ids: tuple[str, ...] = (),
    component_ids: tuple[str, ...] = (),
) -> EvidenceScope:
    """建立 Case、运行 ID、dt 和窗口之间的统一关联。"""

    return EvidenceScope(
        case_id=request.case_id,
        dt=request.target_dt,
        run_ids=run_ids or {},
        windows=tuple(
            QualityWindow.model_validate(window) if isinstance(window, dict) else window
            for window in request.stream_windows
        ),
        dataset_ids=dataset_ids,
        component_ids=component_ids,
    )


def parse_datetime(value: object) -> datetime | None:
    """尽量把外部时间字段转换成带时区的时间。"""

    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip().replace("GMT", "+00:00").replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def compact_dict(payload: dict[str, object]) -> dict[str, object]:
    """去掉空值，避免证据文件被大量 null 占满。"""

    return {
        key: value
        for key, value in payload.items()
        if value is not None and value != [] and value != {}
    }
