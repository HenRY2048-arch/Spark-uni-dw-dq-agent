"""Structured target helpers for read-only check recommendations."""

from __future__ import annotations

from crt_agent.contracts.models import CheckTarget, CheckType, FactSheet
from crt_agent.evidence.models import EvidenceBundle

CHECK_TYPE_LABELS: dict[CheckType, str] = {
    "inspect_record": "只读抽查明细记录",
    "compare_values": "只读比较指标值",
    "inspect_event_chain": "只读追踪事件链",
    "inspect_lineage": "只读检查实际血缘",
    "inspect_runtime_status": "只读检查运行状态",
}

CHECK_TYPE_DESCRIPTIONS: dict[CheckType, str] = {
    "inspect_record": "抽查某个 Gate 或数据集下的明细记录、键值或分布。",
    "compare_values": "比较同一指标、同一时间窗或同一锚点两侧的数值差异。",
    "inspect_event_chain": "追踪同一用户、会话或内容相关事件的出现顺序和缺失关系。",
    "inspect_lineage": "核查实际输入输出 Dataset、OpenLineage 生产端状态或血缘覆盖范围。",
    "inspect_runtime_status": "核查 Spark、Airflow 或 Generator 的失败、停止和运行产物状态。",
}


def collect_allowed_check_targets(
    bundle: EvidenceBundle,
    fact_sheet: FactSheet,
) -> CheckTarget:
    """Collect target identifiers that the current facts and evidence can resolve."""

    facts = (*fact_sheet.confirmed_facts, *fact_sheet.conflicts)
    allowed_evidence_ids = set(fact_sheet.evidence_refs)
    for fact in facts:
        allowed_evidence_ids.update(fact.evidence_refs)
    evidence_items = (item for item in bundle.items if item.evidence_id in allowed_evidence_ids)

    gate_ids = {gate_id for fact in facts for gate_id in fact.gate_ids}
    dataset_ids = {dataset_id for fact in facts for dataset_id in fact.dataset_ids}
    metric_ids = {metric_id for fact in facts for metric_id in fact.metric_ids}
    component_ids = {component_id for fact in facts for component_id in fact.component_ids}
    window_names = {window_name for fact in facts for window_name in fact.window_names}

    for item in evidence_items:
        dataset_ids.update(item.scope.dataset_ids)
        component_ids.update(item.scope.component_ids)
        window_names.update(window.name for window in item.scope.windows)

    return CheckTarget(
        gate_ids=tuple(sorted(gate_ids)),
        dataset_ids=tuple(sorted(dataset_ids)),
        metric_ids=tuple(sorted(metric_ids)),
        component_ids=tuple(sorted(component_ids)),
        window_names=tuple(sorted(window_names)),
    )


def validate_check_target(
    target: CheckTarget,
    allowed: CheckTarget,
) -> tuple[str, ...]:
    """Return errors for target identifiers absent from the current evidence."""

    errors: list[str] = []
    for field_name in (
        "gate_ids",
        "dataset_ids",
        "metric_ids",
        "component_ids",
        "window_names",
    ):
        requested = set(getattr(target, field_name))
        known = set(getattr(allowed, field_name))
        unknown = sorted(requested - known)
        if unknown:
            errors.append(f"target.{field_name} 包含当前证据中不存在的标识：" + ", ".join(unknown))
    return tuple(errors)


def render_check_statement(
    check_type: CheckType,
    target: CheckTarget,
    rationale: str,
) -> str:
    """Render a stable human-readable statement from structured check fields."""

    scope: list[str] = []
    if target.gate_ids:
        scope.append("门禁 " + ", ".join(target.gate_ids))
    if target.dataset_ids:
        scope.append("数据 " + ", ".join(target.dataset_ids))
    if target.metric_ids:
        scope.append("指标 " + ", ".join(target.metric_ids))
    if target.component_ids:
        scope.append("组件 " + ", ".join(target.component_ids))
    if target.window_names:
        scope.append("窗口 " + ", ".join(target.window_names))

    prefix = CHECK_TYPE_LABELS[check_type]
    if scope:
        prefix += "（" + "；".join(scope) + "）"
    reason = rationale.strip()
    return f"{prefix}：{reason}" if reason else prefix
