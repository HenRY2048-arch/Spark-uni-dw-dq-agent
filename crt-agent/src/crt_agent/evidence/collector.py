"""并行采集六类证据，并生成统一的 EvidenceBundle。"""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Iterable

from .models import (
    CollectionIssue,
    CollectionStatus,
    EvidenceBundle,
    EvidenceCollectionRequest,
    EvidenceCoverage,
    EvidenceItem,
    EvidenceType,
    IssueSeverity,
    SourceStatus,
)
from .source import EvidenceSource, SourceEvidence
from .store import EvidenceStore


class EvidenceCollector:
    """证据采集层的统一编排器。

    它负责做三件事：
    1. 并行调用已经注册的证据来源；
    2. 把来源结果汇总成 Bundle，并明确记录缺失和异常；
    3. 把最终证据账本持久化。

    Collector 不推导 Fact，也不调用 LLM，因此不会把“采集到了什么”升级成
    “问题为什么发生”。
    """

    def __init__(
        self,
        sources: Iterable[EvidenceSource],
        *,
        store: EvidenceStore,
    ) -> None:
        indexed: dict[str, EvidenceSource] = {}
        for source in sources:
            if source.source_name in indexed:
                raise ValueError(f"证据来源名称重复：{source.source_name}")
            indexed[source.source_name] = source
        self._sources = indexed
        self._store = store

    @property
    def source_names(self) -> tuple[str, ...]:
        """返回已注册来源，便于 CLI 或上层展示。"""

        return tuple(sorted(self._sources))

    async def collect(
        self,
        request: EvidenceCollectionRequest,
        *,
        only_sources: Iterable[str] | None = None,
        previous_bundle: EvidenceBundle | None = None,
    ) -> EvidenceBundle:
        """执行一次采集。

        `only_sources` 用于按需补采，例如证据充分性判断后只追加 Probe。
        提供 `previous_bundle` 时，新证据会与旧 Bundle 合并成新快照。
        """

        if previous_bundle is not None and only_sources is None:
            raise ValueError("追加采集时必须指定 only_sources")
        if previous_bundle is not None and previous_bundle.case_id != request.case_id:
            raise ValueError("previous_bundle 与当前请求的 case_id 不一致")

        selected_sources = self._select_sources(request, only_sources)
        results = tuple(
            await asyncio.gather(
                *(self._collect_one(source, request) for source in selected_sources),
                return_exceptions=False,
            )
        )

        new_items, item_issues = self._validate_items(request, results)
        new_issues = tuple(issue for result in results for issue in result.issues) + item_issues
        coverage = tuple(self._coverage_for(result, request) for result in results)

        if previous_bundle is None:
            items = self._deduplicate_items(new_items)
            all_issues = new_issues
            all_coverage = coverage
        else:
            selected_names = {result.source_name for result in results}
            selected_types = {result.evidence_type for result in results}
            items = self._deduplicate_items(previous_bundle.items + new_items)
            all_issues = (
                tuple(
                    issue
                    for issue in previous_bundle.issues
                    if issue.evidence_type not in selected_types
                )
                + new_issues
            )
            all_coverage = (
                tuple(
                    row for row in previous_bundle.coverage if row.source_name not in selected_names
                )
                + coverage
            )

        all_coverage = self._add_missing_required_types(request, all_coverage)
        status = self._collection_status(request, items, all_coverage, all_issues)
        bundle = EvidenceBundle(
            bundle_id=self._bundle_id(request, items, all_coverage, all_issues),
            case_id=request.case_id,
            collection_id=request.collection_id,
            status=status,
            items=items,
            coverage=tuple(sorted(all_coverage, key=lambda row: row.source_name)),
            issues=all_issues,
        )
        return await self._store.save(bundle)

    async def collect_full(self, request: EvidenceCollectionRequest) -> EvidenceBundle:
        """首次执行时使用，按请求中的 required/optional 类型选择来源。"""

        return await self.collect(request)

    async def collect_incremental(
        self,
        request: EvidenceCollectionRequest,
        previous_bundle: EvidenceBundle,
        *,
        source_names: Iterable[str],
    ) -> EvidenceBundle:
        """在已有 Bundle 上追加证据，例如执行授权 Probe。"""

        return await self.collect(
            request,
            only_sources=source_names,
            previous_bundle=previous_bundle,
        )

    async def append_items(
        self,
        request: EvidenceCollectionRequest,
        previous_bundle: EvidenceBundle,
        *,
        source_name: str,
        evidence_type: EvidenceType,
        items: Iterable[EvidenceItem],
        issues: Iterable[CollectionIssue] = (),
    ) -> EvidenceBundle:
        """Append directly produced evidence, used by controlled Cube probes."""

        if previous_bundle.case_id != request.case_id:
            raise ValueError("previous_bundle 与当前请求的 case_id 不一致")
        result = SourceEvidence(
            source_name=source_name,
            evidence_type=evidence_type,
            items=tuple(items),
            issues=tuple(issues),
        )
        new_items, item_issues = self._validate_items(request, (result,))
        new_issues = result.issues + item_issues
        coverage = (self._coverage_for(result, request),)
        all_items = self._deduplicate_items(previous_bundle.items + new_items)
        all_issues = (
            tuple(issue for issue in previous_bundle.issues if issue.evidence_type != evidence_type)
            + new_issues
        )
        all_coverage = (
            tuple(row for row in previous_bundle.coverage if row.source_name != source_name)
            + coverage
        )
        all_coverage = self._add_missing_required_types(request, all_coverage)
        bundle = EvidenceBundle(
            bundle_id=self._bundle_id(request, all_items, all_coverage, all_issues),
            case_id=request.case_id,
            collection_id=request.collection_id,
            status=self._collection_status(request, all_items, all_coverage, all_issues),
            items=all_items,
            coverage=tuple(sorted(all_coverage, key=lambda row: row.source_name)),
            issues=all_issues,
        )
        return await self._store.save(bundle)

    def _select_sources(
        self,
        request: EvidenceCollectionRequest,
        only_sources: Iterable[str] | None,
    ) -> tuple[EvidenceSource, ...]:
        if only_sources is not None:
            requested = tuple(sorted(set(only_sources)))
            unknown = [name for name in requested if name not in self._sources]
            if unknown:
                raise ValueError(f"未知证据来源：{', '.join(unknown)}")
            return tuple(self._sources[name] for name in requested)

        enabled_types = set(request.required_evidence_types) | set(request.optional_evidence_types)
        return tuple(
            source
            for _, source in sorted(self._sources.items())
            if source.evidence_type in enabled_types
        )

    async def _collect_one(
        self,
        source: EvidenceSource,
        request: EvidenceCollectionRequest,
    ) -> SourceEvidence:
        """单来源异常必须被转换成 coverage，而不是拖垮其他来源。"""

        try:
            result = await source.collect(request)
        except Exception as exc:
            issue = CollectionIssue(
                code="EVIDENCE_SOURCE_FAILED",
                message=f"{source.source_name} 采集失败：{exc}",
                severity=IssueSeverity.ERROR,
                source=source.source_name,
                evidence_type=source.evidence_type,
            )
            return SourceEvidence(
                source_name=source.source_name,
                evidence_type=source.evidence_type,
                issues=(issue,),
            )

        if result.source_name != source.source_name:
            return SourceEvidence(
                source_name=source.source_name,
                evidence_type=source.evidence_type,
                issues=(
                    CollectionIssue(
                        code="SOURCE_NAME_MISMATCH",
                        message=(
                            f"来源返回名称 {result.source_name!r}，"
                            f"注册名称为 {source.source_name!r}"
                        ),
                        severity=IssueSeverity.ERROR,
                        source=source.source_name,
                        evidence_type=source.evidence_type,
                    ),
                ),
            )
        if result.evidence_type != source.evidence_type:
            return SourceEvidence(
                source_name=source.source_name,
                evidence_type=source.evidence_type,
                issues=(
                    CollectionIssue(
                        code="EVIDENCE_TYPE_MISMATCH",
                        message=(
                            f"来源返回类型 {result.evidence_type.value!r}，"
                            f"注册类型为 {source.evidence_type.value!r}"
                        ),
                        severity=IssueSeverity.ERROR,
                        source=source.source_name,
                        evidence_type=source.evidence_type,
                    ),
                ),
            )
        item_issues = tuple(issue for item in result.items for issue in item.issues)
        if item_issues:
            return SourceEvidence(
                source_name=result.source_name,
                evidence_type=result.evidence_type,
                items=result.items,
                issues=self._merge_issues(result.issues + item_issues),
                skipped_reason=result.skipped_reason,
            )
        return result

    @staticmethod
    def _merge_issues(
        issues: tuple[CollectionIssue, ...],
    ) -> tuple[CollectionIssue, ...]:
        """按问题内容去重，避免同一个 Finding 问题从多个层级重复进入 Bundle。"""

        indexed = {
            (issue.code, issue.source, issue.message, issue.item_id): issue for issue in issues
        }
        return tuple(indexed.values())

    @staticmethod
    def _validate_items(
        request: EvidenceCollectionRequest,
        results: tuple[SourceEvidence, ...],
    ) -> tuple[tuple[EvidenceItem, ...], tuple[CollectionIssue, ...]]:
        """检查来源返回的证据是否属于当前 Case 和声明的证据类型。"""

        items: list[EvidenceItem] = []
        issues: list[CollectionIssue] = []
        for result in results:
            for item in result.items:
                if item.scope.case_id != request.case_id:
                    issues.append(
                        CollectionIssue(
                            code="EVIDENCE_CASE_MISMATCH",
                            message=(
                                f"证据 {item.evidence_id} 的 case_id="
                                f"{item.scope.case_id!r}，当前 Case={request.case_id!r}"
                            ),
                            severity=IssueSeverity.ERROR,
                            source=result.source_name,
                            evidence_type=result.evidence_type,
                            item_id=item.evidence_id,
                        )
                    )
                    continue
                if item.evidence_type != result.evidence_type:
                    issues.append(
                        CollectionIssue(
                            code="EVIDENCE_ITEM_TYPE_MISMATCH",
                            message=(
                                f"证据 {item.evidence_id} 类型为 "
                                f"{item.evidence_type.value!r}，来源声明为 "
                                f"{result.evidence_type.value!r}"
                            ),
                            severity=IssueSeverity.ERROR,
                            source=result.source_name,
                            evidence_type=result.evidence_type,
                            item_id=item.evidence_id,
                        )
                    )
                    continue
                items.append(item)
        return tuple(items), tuple(issues)

    @staticmethod
    def _coverage_for(
        result: SourceEvidence,
        request: EvidenceCollectionRequest,
    ) -> EvidenceCoverage:
        if result.skipped_reason:
            status = SourceStatus.SKIPPED
            reason = result.skipped_reason
        elif not result.items and any(
            issue.severity == IssueSeverity.ERROR for issue in result.issues
        ):
            status = SourceStatus.INVALID
            reason = "；".join(issue.message for issue in result.issues)
        elif not result.items:
            status = SourceStatus.MISSING
            reason = "来源没有返回任何证据"
        elif any(
            issue.severity in {IssueSeverity.WARNING, IssueSeverity.ERROR}
            for issue in result.issues
        ):
            status = SourceStatus.PARTIAL
            reason = "；".join(issue.message for issue in result.issues)
        else:
            status = SourceStatus.COMPLETE
            reason = ""

        return EvidenceCoverage(
            source_name=result.source_name,
            evidence_type=result.evidence_type,
            required=result.evidence_type in request.required_evidence_types,
            status=status,
            item_count=len(result.items),
            reason=reason,
        )

    @staticmethod
    def _add_missing_required_types(
        request: EvidenceCollectionRequest,
        coverage: tuple[EvidenceCoverage, ...],
    ) -> tuple[EvidenceCoverage, ...]:
        present_types = {row.evidence_type for row in coverage}
        missing = [
            EvidenceCoverage(
                source_name=f"unregistered:{evidence_type.value}",
                evidence_type=evidence_type,
                required=True,
                status=SourceStatus.MISSING,
                item_count=0,
                reason="没有注册该类型的证据来源",
            )
            for evidence_type in request.required_evidence_types
            if evidence_type not in present_types
        ]
        return coverage + tuple(missing)

    @staticmethod
    def _collection_status(
        request: EvidenceCollectionRequest,
        items: tuple[EvidenceItem, ...],
        coverage: tuple[EvidenceCoverage, ...],
        issues: tuple[CollectionIssue, ...],
    ) -> CollectionStatus:
        required = tuple(row for row in coverage if row.required)
        if any(row.status == SourceStatus.INVALID for row in required):
            return CollectionStatus.INVALID
        if any(
            row.status in {SourceStatus.MISSING, SourceStatus.SKIPPED, SourceStatus.PARTIAL}
            for row in required
        ):
            return CollectionStatus.PARTIAL
        if not items:
            return CollectionStatus.EMPTY
        if any(issue.severity == IssueSeverity.ERROR for issue in issues):
            return CollectionStatus.INVALID
        if issues:
            return CollectionStatus.PARTIAL
        return CollectionStatus.COMPLETE

    @staticmethod
    def _deduplicate_items(items: tuple[EvidenceItem, ...]) -> tuple[EvidenceItem, ...]:
        indexed = {item.evidence_id: item for item in items}
        return tuple(indexed[key] for key in sorted(indexed))

    @staticmethod
    def _bundle_id(
        request: EvidenceCollectionRequest,
        items: tuple[EvidenceItem, ...],
        coverage: tuple[EvidenceCoverage, ...],
        issues: tuple[CollectionIssue, ...],
    ) -> str:
        material = "\n".join(
            [
                request.case_id,
                request.collection_id,
                *(item.evidence_id for item in items),
                *(f"{row.source_name}:{row.status.value}" for row in coverage),
                *(f"{issue.code}:{issue.message}" for issue in issues),
            ]
        )
        digest = hashlib.sha256(material.encode("utf-8")).hexdigest()[:24]
        return f"bundle-{digest}"
