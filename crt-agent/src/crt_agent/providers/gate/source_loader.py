"""并行读取 GateProvider 所需的三类原始来源。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from typing import TypeVar

from .artifact_reader import GateArtifactReader
from .manifest_models import PartitionStatusRecord
from .ops_reader import GateOpsReader
from .provider_models import EvidenceIssue, GateEvidenceRequest, GateSourceBundle

_T = TypeVar("_T")


class GateSourceLoader:
    """读取 report、manifest 和 partition status，并收集读取问题。"""

    def __init__(
        self,
        artifact_reader: GateArtifactReader,
        ops_reader: GateOpsReader,
    ) -> None:
        self._artifact_reader = artifact_reader
        self._ops_reader = ops_reader

    async def load(self, request: GateEvidenceRequest) -> GateSourceBundle:
        issues: list[EvidenceIssue] = []
        report_task = self._capture(
            "gate_report",
            self._artifact_reader.read_report(request.gate_run_id),
            issues,
            error_severity=True,
        )
        manifest_task = self._capture(
            "run_manifest",
            self._ops_reader.read_manifest(
                request.gate_run_id,
                target_dt=request.target_dt,
            ),
            issues,
            error_severity=False,
        )
        partition_task = (
            self._capture(
                "partition_status",
                self._ops_reader.read_partition_status(request.target_dt),
                issues,
                error_severity=False,
            )
            if request.include_partition_status
            else _empty_partition_status()
        )
        report, manifest, partition_status = await asyncio.gather(
            report_task,
            manifest_task,
            partition_task,
        )
        return GateSourceBundle(
            report=report,
            manifest=manifest or [],
            partition_status=partition_status or [],
            issues=issues,
        )

    async def _capture(
        self,
        source: str,
        awaitable: Awaitable[_T],
        issues: list[EvidenceIssue],
        *,
        error_severity: bool,
    ) -> _T | None:
        try:
            return await awaitable
        except Exception as exc:
            code = "SOURCE_NOT_FOUND" if _looks_not_found(exc) else "SOURCE_READ_FAILED"
            issues.append(
                EvidenceIssue(
                    code=code,
                    message=f"{source} 读取失败：{exc}",
                    severity="error" if error_severity else "warning",
                    source=source,
                )
            )
            return None


async def _empty_partition_status() -> list[PartitionStatusRecord]:
    return []


def _looks_not_found(exc: Exception) -> bool:
    text = f"{type(exc).__name__} {exc}".lower()
    return any(marker in text for marker in ("404", "nosuchkey", "not found", "no such file"))
