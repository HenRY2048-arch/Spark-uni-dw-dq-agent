"""Gate 证据链完整性政策。"""

from __future__ import annotations

from .provider_models import (
    EvidenceIssue,
    GateIntegrity,
    GateSourceBundle,
    IntegrityStatus,
)


class GateIntegrityPolicy:
    """把读取与对齐问题汇总为完整、部分、无效或未找到。"""

    def assess(
        self,
        sources: GateSourceBundle,
        issues: list[EvidenceIssue],
    ) -> GateIntegrity:
        reasons = [issue.message for issue in issues]
        if sources.report is None:
            status: IntegrityStatus = (
                "not_found"
                if any(issue.code == "SOURCE_NOT_FOUND" for issue in issues)
                else "invalid"
            )
            return GateIntegrity(status=status, reasons=reasons)
        if any(issue.severity == "error" for issue in issues):
            return GateIntegrity(status="invalid", reasons=reasons)
        if issues or not sources.manifest:
            return GateIntegrity(status="partial", reasons=reasons)
        return GateIntegrity(status="complete", reasons=[])
