"""把历史 Markdown/JSON 文档接入统一证据层。"""

from __future__ import annotations

from datetime import UTC, datetime

from crt_agent.providers.history import HistoryFileReader

from ..models import (
    CollectionIssue,
    EvidenceAuthority,
    EvidenceCollectionRequest,
    EvidenceItem,
    EvidenceType,
    IssueSeverity,
)
from ..source import EvidenceSource, SourceEvidence
from .common import scope_for


class HistoryEvidenceSource(EvidenceSource):
    """读取人工维护的历史文档。

    历史文档只作为参考证据，不能单独确认当前问题，也不能提高当前假设的权威
    级别。
    """

    def __init__(self, reader: HistoryFileReader | None = None) -> None:
        self._reader = reader or HistoryFileReader()

    @property
    def source_name(self) -> str:
        return "history"

    @property
    def evidence_type(self) -> EvidenceType:
        return EvidenceType.HISTORY

    async def collect(self, request: EvidenceCollectionRequest) -> SourceEvidence:
        if not request.history_paths:
            return SourceEvidence(
                source_name=self.source_name,
                evidence_type=self.evidence_type,
                skipped_reason="本次没有配置历史文档",
            )

        items: list[EvidenceItem] = []
        issues: list[CollectionIssue] = []
        for path in request.history_paths:
            try:
                document = await self._reader.read(path)
                items.append(
                    EvidenceItem.build(
                        evidence_type=self.evidence_type,
                        subtype=document.suffix.removeprefix("."),
                        authority=EvidenceAuthority.HISTORY_REFERENCE,
                        source_system="history-document",
                        source_key=(
                            f"{document.path}:{document.modified_at}:{len(document.content)}"
                        ),
                        summary=f"历史文档 {document.path.name}",
                        payload={
                            "path": str(document.path),
                            "suffix": document.suffix,
                            "modified_at": document.modified_at,
                            "content": document.content,
                        },
                        scope=scope_for(request),
                        raw_refs=(str(document.path),),
                        observed_at=datetime.fromtimestamp(
                            document.modified_at,
                            tz=UTC,
                        ),
                    )
                )
            except Exception as exc:
                issues.append(
                    CollectionIssue(
                        code="HISTORY_DOCUMENT_READ_FAILED",
                        message=f"历史文档 {path} 读取失败：{exc}",
                        severity=IssueSeverity.ERROR,
                        source=self.source_name,
                        evidence_type=self.evidence_type,
                    )
                )
        return SourceEvidence(
            source_name=self.source_name,
            evidence_type=self.evidence_type,
            items=tuple(items),
            issues=tuple(issues),
        )
