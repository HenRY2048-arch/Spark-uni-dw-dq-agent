"""校验 Gate 三类来源是否属于同一分析范围。"""

from __future__ import annotations

from .provider_models import EvidenceIssue, GateEvidenceRequest, GateSourceBundle


class GateIdentityValidator:
    """检查 run_id、dt、contract hash 和 input fingerprint。"""

    def validate(
        self,
        request: GateEvidenceRequest,
        sources: GateSourceBundle,
    ) -> list[EvidenceIssue]:
        issues: list[EvidenceIssue] = []
        report = sources.report
        if report is not None and report.run_id != request.gate_run_id:
            issues.append(
                _error(
                    "RUN_ID_MISMATCH",
                    "gate_report",
                    f"report.run_id={report.run_id!r}，请求值={request.gate_run_id!r}",
                )
            )
        self._validate_manifest_run_ids(request, sources, issues)
        self._validate_manifest_dates(request, sources, issues)
        self._validate_report_manifest_values(sources, issues)
        return issues

    def _validate_manifest_run_ids(
        self,
        request: GateEvidenceRequest,
        sources: GateSourceBundle,
        issues: list[EvidenceIssue],
    ) -> None:
        run_ids = {row.run_id for row in sources.manifest}
        if len(run_ids) > 1:
            issues.append(
                _error(
                    "MANIFEST_MULTIPLE_RUN_IDS",
                    "run_manifest",
                    f"manifest 包含多个 run_id：{sorted(run_ids)}",
                )
            )
        elif run_ids and request.gate_run_id not in run_ids:
            issues.append(
                _error(
                    "RUN_ID_MISMATCH",
                    "run_manifest",
                    f"manifest.run_id={next(iter(run_ids))!r}，请求值={request.gate_run_id!r}",
                )
            )

    def _validate_manifest_dates(
        self,
        request: GateEvidenceRequest,
        sources: GateSourceBundle,
        issues: list[EvidenceIssue],
    ) -> None:
        dates = {row.dt for row in sources.manifest}
        if len(dates) > 1:
            issues.append(
                _error(
                    "MANIFEST_MULTIPLE_DATES",
                    "run_manifest",
                    f"manifest 包含多个 dt：{sorted(dates)}",
                )
            )
        elif dates and request.target_dt not in dates:
            issues.append(
                _error(
                    "DT_MISMATCH",
                    "run_manifest",
                    f"manifest.dt={next(iter(dates))!r}，请求值={request.target_dt!r}",
                )
            )

    def _validate_report_manifest_values(
        self,
        sources: GateSourceBundle,
        issues: list[EvidenceIssue],
    ) -> None:
        report = sources.report
        if report is None or not sources.manifest:
            return
        pairs = (
            (
                "contract_hash",
                report.contract_hash,
                {row.contract_hash for row in sources.manifest},
            ),
            (
                "input_fingerprint",
                report.input_fingerprint,
                {row.input_fingerprint for row in sources.manifest},
            ),
        )
        for field_name, report_value, manifest_values in pairs:
            if manifest_values != {report_value}:
                issues.append(
                    _error(
                        f"{field_name.upper()}_MISMATCH",
                        "run_manifest",
                        f"{field_name} report={report_value!r}，manifest={sorted(manifest_values)}",
                    )
                )


def _error(code: str, source: str, message: str) -> EvidenceIssue:
    return EvidenceIssue(
        code=code,
        message=message,
        severity="error",
        source=source,
    )
