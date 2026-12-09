"""读取 Gate 的多份结果，检查是否一致，并整理成证据。"""

from __future__ import annotations

import asyncio

from crt_agent.providers.common import (
    EvidenceIssue,
    assess_integrity,
    capture_source,
    compare_field,
    compare_sets,
    issue_error,
    issue_warning,
)

from .artifact_reader import GateArtifactReader
from .dataset_resolver import EmptyGateDatasetResolver, GateDatasetResolver
from .manifest_models import GateManifestRecord, PartitionStatusRecord
from .models import GateItemArtifact
from .ops_reader import GateOpsReader
from .provider_models import (
    DatasetReference,
    GateEvidenceRequest,
    GateEvidenceResult,
    GateFindingEvidence,
    GateSourceBundle,
)


class GateProvider:
    """把 Gate 的多份运行结果整理成一份可追溯证据。

    Gate 会留下三类内容：Gate 报告、逐规则运行清单和逐表可信状态。
    这个类负责读取这三类内容，检查它们是否属于同一次运行、是否完整，
    最后生成 Finding 和问题列表。
    """

    def __init__(
        self,
        artifact_reader: GateArtifactReader,
        ops_reader: GateOpsReader,
        dataset_resolver: GateDatasetResolver | None = None,
    ) -> None:
        self._artifact_reader = artifact_reader
        self._ops_reader = ops_reader
        self._dataset_resolver = dataset_resolver or EmptyGateDatasetResolver()

    async def build_evidence(self, request: GateEvidenceRequest) -> GateEvidenceResult:
        """构建本次 Gate 证据。

        这是调用方唯一需要的方法。即使部分可选来源缺失，也会尽量返回
        已有证据和问题列表，而不是直接丢掉整份结果。
        """
        # sources 表示“实际读取到了什么”，不代表这些数据已经通过校验。
        sources = await self._load_sources(request)

        # issues 会贯穿整个过程：读取失败、字段冲突和集合缺失都会追加到这里。
        issues = list(sources.issues)

        # 检查 Gate 报告和运行清单是否描述同一次运行、同一天的数据。
        issues.extend(self._validate_identity(request, sources))

        # 默认分析整份 Gate；也可以只分析指定的几个 Gate ID。
        selected, selection_issues = self._select_findings(sources, request)
        issues.extend(selection_issues)

        # 运行清单是一行一条 Gate 记录。这里按 Gate ID 建索引，并检查重复。
        manifest_index, index_issues = self._index_manifest(sources.manifest)
        issues.extend(index_issues)

        # Gate 报告和运行清单应该包含同一组 Gate。这里记录缺少或多出的部分。
        issues.extend(self._reconcile_gate_set(selected, manifest_index, request))

        # 每条 Gate 结果在这里从原始 JSON 记录转换成可给下游使用的证据。
        policy_version = sources.report.policy_version if sources.report is not None else "unknown"
        findings = [
            self._build_finding(
                item,
                manifest_index.get(item.id),
                request,
                policy_version,
                issues,
            )
            for item in selected
        ]

        # 完整度规则：
        # report 不存在 -> not_found/invalid；
        # 有 error 问题 -> invalid；
        # 只有 warning 问题 -> partial；
        # 完全没有问题 -> complete。
        return GateEvidenceResult(
            request=request,
            integrity=assess_integrity(
                primary_available=sources.report is not None,
                issues=issues,
            ),
            findings=findings,
            issues=issues,
            # 记录原始数据来自哪个文件或表，方便以后追溯。
            source_refs=self._source_refs(request),
            # 同时保留 Gate 自带限制和本次读取过程产生的 warning。
            limitations=(sources.report.limitations if sources.report is not None else [])
            + [issue.message for issue in issues if issue.severity == "warning"],
        )

    async def _load_sources(self, request: GateEvidenceRequest) -> GateSourceBundle:
        """并行读取 Gate 报告、运行清单和逐表状态。"""
        # 定义三个任务，用于读取三类 Gate 数据。
        # Gate 报告是主来源；没有它就无法生成 Gate Finding。
        report_task = asyncio.create_task(
            capture_source(
                "gate_report",
                self._artifact_reader.read_report(request.gate_run_id),
                required=True,
            )
        )
        # 运行清单用于核对每条 Gate 的状态、动作、日期和版本。
        manifest_task = asyncio.create_task(
            capture_source(
                "run_manifest",
                self._ops_reader.read_manifest(
                    request.gate_run_id,
                    target_dt=request.target_dt,
                ),
                required=False,
            )
        )
        # 逐表状态是可选项；人工调试时可以跳过。
        partition_task = asyncio.create_task(
            capture_source(
                "partition_status",
                self._ops_reader.read_partition_status(request.target_dt),
                required=False,
            )
            if request.include_partition_status
            else _empty_source_result()
        )
        # 三个读取任务已经同时开始，这里等待各自结果。
        report, report_issue = await report_task
        manifest, manifest_issue = await manifest_task
        partition_status, partition_issue = await partition_task
        # 只保留真正发生的读取问题。
        issues = [
            issue for issue in (report_issue, manifest_issue, partition_issue) if issue is not None
        ]
        return GateSourceBundle(
            report=report,
            manifest=manifest or [],
            partition_status=partition_status or [],
            issues=issues,
        )

    def _validate_identity(
        self,
        request: GateEvidenceRequest,
        sources: GateSourceBundle,
    ) -> list[EvidenceIssue]:
        """检查三类来源是否属于同一次 Gate 运行。"""
        issues: list[EvidenceIssue] = []
        # 报告中的 run_id 必须与请求一致。
        if sources.report is not None:
            issues.extend(
                compare_field(
                    "run_id",
                    request.gate_run_id,
                    {sources.report.run_id},
                    source="gate_report",
                )
            )
        # 运行清单中所有行应该属于同一个 run_id。
        manifest_run_ids = {row.run_id for row in sources.manifest}
        issues.extend(
            compare_field(
                "run_id",
                request.gate_run_id,
                manifest_run_ids,
                source="run_manifest",
                ignore_empty=True,
            )
        )
        # 运行清单中所有行也应该属于请求指定的那一天。
        issues.extend(
            compare_field(
                "dt",
                request.target_dt,
                {row.dt for row in sources.manifest},
                source="run_manifest",
                ignore_empty=True,
            )
        )
        # 只有报告和运行清单都存在时，才能核对版本和输入指纹。
        report = sources.report
        if report is not None and sources.manifest:
            issues.extend(
                compare_field(
                    "contract_hash",
                    report.contract_hash,
                    {row.contract_hash for row in sources.manifest},
                    source="run_manifest",
                )
            )
            issues.extend(
                compare_field(
                    "input_fingerprint",
                    report.input_fingerprint,
                    {row.input_fingerprint for row in sources.manifest},
                    source="run_manifest",
                )
            )
        return issues

    def _select_findings(
        self,
        sources: GateSourceBundle,
        request: GateEvidenceRequest,
    ) -> tuple[list[GateItemArtifact], list[EvidenceIssue]]:
        """选择本次要输出的 Gate 结果。"""
        # 没有 Gate 报告时，没有 Finding 可以生成。
        if sources.report is None:
            return [], []
        # 没有指定 focus 时，默认分析整份报告。
        if not request.focus_finding_ids:
            return list(sources.report.gates), []
        # 只保留调用方点名的 Gate ID。
        focus = set(request.focus_finding_ids)
        selected = [item for item in sources.report.gates if item.id in focus]
        found = {item.id for item in selected}
        # 点名的 Gate 可能根本不存在，所以把找不到的 ID 记录下来。
        return selected, [
            issue_warning(
                "FOCUS_GATE_NOT_FOUND",
                "gate_report",
                f"focus Gate 不在 report 中：{gate_id}",
                gate_id,
            )
            for gate_id in sorted(focus - found)
        ]

    def _index_manifest(
        self,
        rows: list[GateManifestRecord],
    ) -> tuple[dict[str, GateManifestRecord], list[EvidenceIssue]]:
        """按 Gate ID 整理运行清单，并检查同一个 ID 是否重复。"""
        indexed: dict[str, GateManifestRecord] = {}
        issues: list[EvidenceIssue] = []
        for row in rows:
            # 正常一次运行中，同一个 Gate ID 只应该出现一次。
            if row.gate_id in indexed:
                issues.append(
                    issue_error(
                        "DUPLICATE_GATE_ID",
                        "run_manifest",
                        f"manifest 中 Gate ID 重复：{row.gate_id}",
                        row.gate_id,
                    )
                )
                continue
            # 保存索引，后续可以通过 Gate ID 直接找到对应行。
            indexed[row.gate_id] = row
        return indexed, issues

    def _reconcile_gate_set(
        self,
        selected: list[GateItemArtifact],
        manifest_index: dict[str, GateManifestRecord],
        request: GateEvidenceRequest,
    ) -> list[EvidenceIssue]:
        """比较 Gate 报告和运行清单是否包含同一组 Gate。"""
        report_ids = {item.id for item in selected}
        # 同时检查两个方向：
        # 报告有但清单没有；清单有但报告没有。
        issues = compare_sets(
            "Gate ID",
            report_ids,
            set(manifest_index),
            source="run_manifest",
            missing_code="GATE_MISSING_IN_MANIFEST",
            extra_code="GATE_MISSING_IN_REPORT",
        )
        # 只分析部分 Gate 时，清单里其他 Gate 多出来是正常的。
        if request.focus_finding_ids:
            return [issue for issue in issues if issue.code != "GATE_MISSING_IN_REPORT"]
        return issues

    def _build_finding(
        self,
        item: GateItemArtifact,
        manifest_row: GateManifestRecord | None,
        request: GateEvidenceRequest,
        policy_version: str,
        issues: list[EvidenceIssue],
    ) -> GateFindingEvidence:
        """把一条原始 Gate 记录转换成 GateFindingEvidence。"""
        # 这条 Finding 自己的问题先单独保存，最后也合并进总 issues。
        finding_issues: list[EvidenceIssue] = []
        # 找不到对应清单行时不阻止输出，但标记无法交叉核对。
        if manifest_row is None:
            finding_issues.append(
                issue_warning(
                    "MANIFEST_ROW_MISSING",
                    "run_manifest",
                    "无法从 manifest 校验这条 Finding",
                    item.id,
                )
            )
        else:
            # 报告和清单中的状态、动作必须一致。
            if item.status != manifest_row.status:
                finding_issues.append(
                    issue_error(
                        "GATE_STATUS_MISMATCH",
                        "gate_report",
                        f"report={item.status}，manifest={manifest_row.status}",
                        item.id,
                    )
                )
            if item.action != manifest_row.action_taken:
                finding_issues.append(
                    issue_error(
                        "GATE_ACTION_MISMATCH",
                        "gate_report",
                        f"report={item.action}，manifest={manifest_row.action_taken}",
                        item.id,
                    )
                )
        # 把 Gate 结果里的表名解析成稳定的 Dataset ID。
        dataset = self._resolve_datasets(item.id, item.table)
        if dataset.unresolved_aliases:
            finding_issues.append(
                issue_warning(
                    "DATASET_UNRESOLVED",
                    "dataset_catalog",
                    f"无法解析 Dataset alias：{', '.join(dataset.unresolved_aliases)}",
                    item.id,
                )
            )
        # 本条 Finding 的问题也需要进入整次构建的总问题列表。
        issues.extend(finding_issues)
        # 原始 Gate 字段保持不变，只补充来源、Dataset 和问题。
        return GateFindingEvidence(
            gate_id=item.id,
            gate_class=item.gate_class,
            level=item.level,
            status=item.status,
            action=item.action,
            metric_value=item.metric_value,
            threshold=item.threshold,
            detail=item.detail,
            table=item.table,
            primary_dataset_id=dataset.primary_dataset_id,
            affected_dataset_ids=dataset.affected_dataset_ids,
            run_id=request.gate_run_id,
            dt=manifest_row.dt if manifest_row is not None else request.target_dt,
            policy_version=policy_version,
            contract_hash=manifest_row.contract_hash if manifest_row is not None else "",
            input_fingerprint=(manifest_row.input_fingerprint if manifest_row is not None else ""),
            raw_refs=[self._artifact_reader.object_key(request.gate_run_id)],
            issues=finding_issues,
        )

    def _resolve_datasets(self, gate_id: str, table_alias: str) -> DatasetReference:
        """把 Gate 表名转换成 Dataset。"""
        return self._dataset_resolver.resolve(gate_id, table_alias)

    def _source_refs(self, request: GateEvidenceRequest) -> dict[str, str]:
        """记录本次证据来自哪些文件和数据表。"""
        refs = {
            "gate_report": self._artifact_reader.object_key(request.gate_run_id),
            "run_manifest": (f"delta_lake.ops.run_manifest?run_id={request.gate_run_id}"),
        }
        if request.include_partition_status:
            refs["partition_status"] = f"delta_lake.ops.partition_status?dt={request.target_dt}"
        return refs


async def _empty_source_result() -> tuple[list[PartitionStatusRecord], None]:
    """表示本次请求不读取 partition_status。"""
    return [], None
