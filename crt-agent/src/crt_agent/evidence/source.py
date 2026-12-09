"""证据来源的统一扩展接口。

新的证据来源只需要继承 `EvidenceSource`，实现 `collect()`。采集器负责并发、
持久化、覆盖状态和 Bundle 汇总，来源本身只负责读取并归一化自己的数据。
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field

from .models import CollectionIssue, EvidenceCollectionRequest, EvidenceItem, EvidenceType


@dataclass(frozen=True)
class SourceEvidence:
    """一个来源返回的标准化采集结果。"""

    source_name: str
    evidence_type: EvidenceType
    items: tuple[EvidenceItem, ...] = ()
    issues: tuple[CollectionIssue, ...] = field(default_factory=tuple)
    skipped_reason: str = ""


class EvidenceSource(ABC):
    """所有可采集来源的基类。

    子类不处理 EvidenceBundle 和持久化，只返回本来源的 EvidenceItem。
    这样新增来源不会改动 Collector，也不会把不同来源的细节带进上层。
    """

    @property
    @abstractmethod
    def source_name(self) -> str:
        """采集器内唯一的来源名称。"""

    @property
    @abstractmethod
    def evidence_type(self) -> EvidenceType:
        """该来源属于六类证据中的哪一类。"""

    @abstractmethod
    async def collect(self, request: EvidenceCollectionRequest) -> SourceEvidence:
        """读取并归一化本来源的证据。"""
