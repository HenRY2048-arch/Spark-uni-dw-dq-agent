"""Versioned Gate semantic catalog derived from the CRT Gate v2 implementation.

The Scala implementation remains the executable authority. This module stores
the interpretation structure and the values that make one Gate concrete.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, model_validator

SlotValueType = Literal[
    "string",
    "integer",
    "number",
    "boolean",
    "string_list",
    "string_map",
    "object",
    "any",
]


class SlotDefinition(BaseModel):
    """定义一个Slot字段的元数据，包括类型、是否必填和说明。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    value_type: SlotValueType
    required: bool = True
    description: str


class SemanticTypeDefinition(BaseModel):
    """定义一个语义类型及其元数据。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    semantic_type_id: str
    name: str
    description: str
    current_version: str


class SemanticTypeVersionDefinition(BaseModel):
    """定义一个语义类型元版本，包括Slot字段、状态、已知限制、所需证据、允许探针、禁止推断等等。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    semantic_type_id: str
    version: str
    slot_schema: dict[str, SlotDefinition]
    status_semantics: dict[str, str]
    known_limitations: tuple[str, ...] = ()
    required_evidence: tuple[str, ...] = ("gate_finding",)
    allowed_probe_ids: tuple[str, ...] = ()
    forbidden_inferences: tuple[str, ...] = ()
    active: bool = True

    @property
    def version_id(self) -> str:
        return semantic_version_id(self.semantic_type_id, self.version)


class GateSemanticDefinition(BaseModel):
    """定义具体Gate的语义实例。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    gate_id: str
    gate_version: str
    name: str
    algorithm_ref: str
    primary_dataset_id: str
    affected_dataset_ids: tuple[str, ...]
    meaning: str
    semantic_type_id: str
    semantic_type_version: str
    slots: dict[str, Any]
    specific_limitations: tuple[str, ...] = ()
    active: bool = True

    @property
    def gate_version_id(self) -> str:
        return gate_version_id(self.gate_id, self.gate_version)


class SemanticCatalogDefinition(BaseModel):
    """把三类目录，即schema版本、语义实例类型、语义实例类型版本包装一起，形成一个完整的语义目录。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "crt-gate-semantic-catalog-v1"
    semantic_types: tuple[SemanticTypeDefinition, ...]
    semantic_type_versions: tuple[SemanticTypeVersionDefinition, ...]
    gates: tuple[GateSemanticDefinition, ...]

    @model_validator(mode="after")
    def validate_references(self) -> SemanticCatalogDefinition:
        type_ids = {item.semantic_type_id for item in self.semantic_types}
        if len(type_ids) != len(self.semantic_types):
            raise ValueError("semantic_type_id must be unique")

        versions = {
            (item.semantic_type_id, item.version): item for item in self.semantic_type_versions
        }
        if len(versions) != len(self.semantic_type_versions):
            raise ValueError("semantic type version must be unique")

        type_current = {item.semantic_type_id: item.current_version for item in self.semantic_types}
        for type_id, current_version in type_current.items():
            if (type_id, current_version) not in versions:
                raise ValueError(
                    f"current semantic version does not exist: {type_id}@{current_version}"
                )
        for (type_id, _), version in versions.items():
            if type_id not in type_ids:
                raise ValueError(f"unknown semantic type in version: {type_id}")

        gate_ids: set[str] = set()
        for gate in self.gates:
            if gate.gate_id in gate_ids:
                raise ValueError(f"duplicate Gate semantic instance: {gate.gate_id}")
            gate_ids.add(gate.gate_id)

            type_version = versions.get((gate.semantic_type_id, gate.semantic_type_version))
            if type_version is None:
                raise ValueError(
                    f"unknown semantic type version for {gate.gate_id}: "
                    f"{gate.semantic_type_id}@{gate.semantic_type_version}"
                )
            _validate_slots(gate.gate_id, gate.slots, type_version.slot_schema)
        return self


def semantic_version_id(semantic_type_id: str, version: str) -> str:
    return f"{semantic_type_id}@{version}"


def gate_version_id(gate_id: str, version: str) -> str:
    return f"{gate_id}@{version}"


def _validate_slots(
    gate_id: str,
    slots: dict[str, Any],
    schema: dict[str, SlotDefinition],
) -> None:
    missing = [
        name for name, definition in schema.items() if definition.required and name not in slots
    ]
    if missing:
        raise ValueError(f"{gate_id} missing semantic slots: {', '.join(sorted(missing))}")

    extra = sorted(set(slots) - set(schema))
    if extra:
        raise ValueError(f"{gate_id} has undeclared semantic slots: {', '.join(extra)}")

    for name, value in slots.items():
        definition = schema[name]
        if not _matches_type(value, definition.value_type):
            raise ValueError(
                f"{gate_id}.{name} must be {definition.value_type}, got {type(value).__name__}"
            )


def _matches_type(value: Any, expected: SlotValueType) -> bool:
    if expected == "any":
        return True
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "string_list":
        return isinstance(value, list) and all(isinstance(item, str) for item in value)
    if expected == "string_map":
        return isinstance(value, dict) and all(
            isinstance(key, str) and isinstance(item, str) for key, item in value.items()
        )
    if expected == "object":
        return isinstance(value, dict)
    return False


_GENERIC_STATUS_SEMANTICS = {
    "pass": "检查条件满足；该 Gate 未发现对应运行正确性异常。",
    "blocked": "检查条件不满足；当前数仓结果不能据此继续当作正确结果。",
}

_RECONCILIATION_STATUS_SEMANTICS = {
    **_GENERIC_STATUS_SEMANTICS,
    "pass_with_limitations": "检查存在已知限制或非阻断差异，结果可分析但不能视为无限制定稿。",
    "needs_confirmation": "现有证据要求人工判断后才能继续。",
}

_SEMANTIC_TYPES = (
    SemanticTypeDefinition(
        semantic_type_id="source_readiness_check",
        name="数据源就绪检查",
        description="确认目标时间范围内所需输入存在且非空。",
        current_version="1",
    ),
    SemanticTypeDefinition(
        semantic_type_id="record_expansion_check",
        name="记录展开守恒检查",
        description="确认父记录中的嵌套元素展开后行数与源数组元素总数一致。",
        current_version="1",
    ),
    SemanticTypeDefinition(
        semantic_type_id="reference_closure_check",
        name="引用闭环检查",
        description="确认事实记录携带的业务引用能在指定上游集合中找到。",
        current_version="1",
    ),
    SemanticTypeDefinition(
        semantic_type_id="record_pairing_check",
        name="记录配对检查",
        description="确认子事件能按业务键和时序条件匹配到前序父事件。",
        current_version="1",
    ),
    SemanticTypeDefinition(
        semantic_type_id="dimension_resolution_check",
        name="维度解析检查",
        description="确认事实中的关键业务键能够在目标维度中找到。",
        current_version="1",
    ),
    SemanticTypeDefinition(
        semantic_type_id="aggregate_conservation_check",
        name="聚合守恒检查",
        description="确认上游明细事实聚合到主题层后没有丢失或重复。",
        current_version="1",
    ),
    SemanticTypeDefinition(
        semantic_type_id="source_reconciliation_check",
        name="独立来源对账",
        description="将数仓结果与独立参考结果按冻结口径比较并解释限制。",
        current_version="1",
    ),
)

_SEMANTIC_TYPE_VERSIONS = (
    SemanticTypeVersionDefinition(
        semantic_type_id="source_readiness_check",
        version="1",
        slot_schema={
            "dataset_id": SlotDefinition(
                value_type="string",
                description="需要检查可读性的数据集 canonical ID。",
            ),
            "partition_scope": SlotDefinition(
                value_type="string",
                description="限定输入范围的时间或分区字段。",
            ),
            "success_condition": SlotDefinition(
                value_type="string",
                description="判定输入可用的条件。",
            ),
        },
        status_semantics=_GENERIC_STATUS_SEMANTICS,
        forbidden_inferences=(
            "不能仅凭输入缺失推断上游业务原因。",
            "不能把数据源不可读解释为后续算法已经执行失败。",
        ),
    ),
    SemanticTypeVersionDefinition(
        semantic_type_id="record_expansion_check",
        version="1",
        slot_schema={
            "source_dataset_id": SlotDefinition(
                value_type="string",
                description="包含嵌套数组的源数据集。",
            ),
            "source_record_type": SlotDefinition(
                value_type="string",
                description="提供嵌套数组的源事件类型。",
            ),
            "expansion_field": SlotDefinition(
                value_type="string",
                description="被展开的数组字段。",
            ),
            "output_dataset_id": SlotDefinition(
                value_type="string",
                description="接收展开结果的数据集。",
            ),
            "expected_count_rule": SlotDefinition(
                value_type="string",
                description="源侧元素总数的计算规则。",
            ),
        },
        status_semantics=_GENERIC_STATUS_SEMANTICS,
        forbidden_inferences=(
            "不能把展开行数不一致直接归因于上游事件重复。",
            "不能把曝光条数解释为曝光 UV。",
        ),
    ),
    SemanticTypeVersionDefinition(
        semantic_type_id="reference_closure_check",
        version="1",
        slot_schema={
            "referencing_datasets": SlotDefinition(
                value_type="string_list",
                description="携带引用的下游数据集。",
            ),
            "referenced_dataset_id": SlotDefinition(
                value_type="string",
                description="应被引用的上游数据集。",
            ),
            "join_keys": SlotDefinition(
                value_type="string_list",
                description="检查引用闭环时使用的业务键。",
            ),
            "applicable_filter": SlotDefinition(
                value_type="string",
                description="只检查哪些记录。",
            ),
            "failure_measure": SlotDefinition(
                value_type="string",
                description="引用无法回查时的计量字段。",
            ),
        },
        status_semantics=_GENERIC_STATUS_SEMANTICS,
        forbidden_inferences=(
            "不能把引用缺失直接解释成业务转化缺失。",
            "不能绕过 user/session/batch 联合键重新构造来源。",
        ),
    ),
    SemanticTypeVersionDefinition(
        semantic_type_id="record_pairing_check",
        version="1",
        slot_schema={
            "child_record": SlotDefinition(
                value_type="string",
                description="需要寻找父事件的子事件。",
            ),
            "parent_record": SlotDefinition(
                value_type="string",
                description="子事件应匹配到的前序事件。",
            ),
            "join_keys": SlotDefinition(
                value_type="string_list",
                description="父子事件配对键。",
            ),
            "temporal_condition": SlotDefinition(
                value_type="string",
                description="父事件必须满足的时序条件。",
            ),
            "output_dataset_id": SlotDefinition(
                value_type="string",
                description="配对结果所在的数据集。",
            ),
            "failure_measure": SlotDefinition(
                value_type="string",
                description="未匹配记录的计量字段。",
            ),
        },
        status_semantics=_GENERIC_STATUS_SEMANTICS,
        forbidden_inferences=(
            "不能把 orphan 直接归因于迟到、事件丢失或键错配中的任意一种。",
            "不能把跨日 enter 视为不存在。",
        ),
    ),
    SemanticTypeVersionDefinition(
        semantic_type_id="dimension_resolution_check",
        version="1",
        slot_schema={
            "fact_datasets": SlotDefinition(
                value_type="string_list",
                description="需要使用维度的明细数据集。",
            ),
            "dimension_datasets": SlotDefinition(
                value_type="string_list",
                description="提供业务键解析的维度数据集。",
            ),
            "key_checks": SlotDefinition(
                value_type="object",
                description="需要检查的业务键和维度映射。",
            ),
            "failure_measure": SlotDefinition(
                value_type="string",
                description="无法解析业务键的计量字段。",
            ),
        },
        status_semantics=_GENERIC_STATUS_SEMANTICS,
        forbidden_inferences=(
            "不能把维度缺失直接解释为内容或用户不存在。",
            "不能把空维度属性当作业务事实。",
        ),
    ),
    SemanticTypeVersionDefinition(
        semantic_type_id="aggregate_conservation_check",
        version="1",
        slot_schema={
            "upstream_datasets": SlotDefinition(
                value_type="string_list",
                description="提供明细事实的上游数据集。",
            ),
            "aggregate_dataset_id": SlotDefinition(
                value_type="string",
                description="主题聚合结果数据集。",
            ),
            "measure_mapping": SlotDefinition(
                value_type="string_map",
                description="聚合字段到上游事实口径的映射。",
            ),
            "equality_rule": SlotDefinition(
                value_type="string",
                description="聚合总量与上游总量应满足的关系。",
            ),
        },
        status_semantics=_GENERIC_STATUS_SEMANTICS,
        forbidden_inferences=(
            "不能只比较一个分项就宣称整张聚合表守恒。",
            "不能把比率字段直接与计数总量相加。",
        ),
    ),
    SemanticTypeVersionDefinition(
        semantic_type_id="source_reconciliation_check",
        version="1",
        slot_schema={
            "candidate_dataset_id": SlotDefinition(
                value_type="string",
                description="数仓生成的待核对结果。",
            ),
            "reference_dataset_id": SlotDefinition(
                value_type="string",
                description="独立参考结果或独立重算结果。",
            ),
            "join_keys": SlotDefinition(
                value_type="string_list",
                description="连接候选结果和参考结果的键。",
            ),
            "comparison_fields": SlotDefinition(
                value_type="string_list",
                description="参与一致性判断的字段。",
            ),
            "acceptance_rule": SlotDefinition(
                value_type="string",
                description="pass、limitation 与 blocked 的判定条件。",
            ),
            "limitation_semantics": SlotDefinition(
                value_type="string",
                description="非阻断差异的业务解释边界。",
            ),
        },
        status_semantics=_RECONCILIATION_STATUS_SEMANTICS,
        known_limitations=("对账结果只能说明候选结果与参考结果的差异，不能单独证明根因。",),
        forbidden_inferences=(
            "不能把血缘或已知限制直接当作根因。",
            "不能把对账差异解释为业务量变化。",
        ),
    ),
)

_GATES = (
    GateSemanticDefinition(
        gate_id="DR-1-01",
        gate_version="gate-v2",
        name="目标日 ODS 事件可读性",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#readiness",
        primary_dataset_id="ods.events",
        affected_dataset_ids=("ods.events",),
        meaning="确认目标事件日的 ODS 事件已落湖且存在可读取记录。",
        semantic_type_id="source_readiness_check",
        semantic_type_version="1",
        slots={
            "dataset_id": "ods.events",
            "partition_scope": "dt = target_dt",
            "success_condition": "目标日事件数 > 0",
        },
    ),
    GateSemanticDefinition(
        gate_id="IV-1-01",
        gate_version="gate-v2",
        name="曝光批次展开守恒",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#exposureInvariant",
        primary_dataset_id="dwd.exposure",
        affected_dataset_ids=("dwd.exposure",),
        meaning="确认 ODS 中去重后的曝光批次 items 数组展开后与 DWD 曝光行数一致。",
        semantic_type_id="record_expansion_check",
        semantic_type_version="1",
        slots={
            "source_dataset_id": "ods.events",
            "source_record_type": "exposure_batch",
            "expansion_field": "items",
            "output_dataset_id": "dwd.exposure",
            "expected_count_rule": (
                "目标 dt 的 ODS 按 event_id 去重后，对 exposure_batch 求和 size(items)"
            ),
        },
    ),
    GateSemanticDefinition(
        gate_id="IV-1-02",
        gate_version="gate-v2",
        name="点击与互动来源链闭环",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#sourceLinkage",
        primary_dataset_id="dwd.click",
        affected_dataset_ids=("dwd.click", "dwd.interaction"),
        meaning="确认带 batch_id 的点击和互动记录能回查到同一用户、会话和曝光批次。",
        semantic_type_id="reference_closure_check",
        semantic_type_version="1",
        slots={
            "referencing_datasets": ["dwd.click", "dwd.interaction"],
            "referenced_dataset_id": "dwd.exposure",
            "join_keys": ["user_id", "session_id", "batch_id"],
            "applicable_filter": "目标 dt 且 batch_id 非空",
            "failure_measure": "无法回查曝光批次的点击或互动行数",
        },
    ),
    GateSemanticDefinition(
        gate_id="IV-1-03",
        gate_version="gate-v2",
        name="消费记录配对闭环",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#consumePairing",
        primary_dataset_id="dwd.consume",
        affected_dataset_ids=("dwd.consume",),
        meaning="确认目标日每条 leave_item 都能匹配到同一用户、会话和内容的前序 enter_item。",
        semantic_type_id="record_pairing_check",
        semantic_type_version="1",
        slots={
            "child_record": "leave_item",
            "parent_record": "enter_item",
            "join_keys": ["user_id", "session_id", "item_id"],
            "temporal_condition": "enter_ts < leave_ts",
            "output_dataset_id": "dwd.consume",
            "failure_measure": "orphan leave 数量",
        },
        specific_limitations=("enter_item 允许来自目标日之前，以覆盖跨日会话。",),
    ),
    GateSemanticDefinition(
        gate_id="IV-1-04",
        gate_version="gate-v2",
        name="DWD 业务键维度解析",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#dimResolution",
        primary_dataset_id="dwd.exposure",
        affected_dataset_ids=(
            "dwd.exposure",
            "dwd.click",
            "dwd.consume",
            "dwd.interaction",
            "dwd.relation",
        ),
        meaning="确认 DWD 内容键能解析到内容维，关注目标用户能解析到用户维。",
        semantic_type_id="dimension_resolution_check",
        semantic_type_version="1",
        slots={
            "fact_datasets": [
                "dwd.exposure",
                "dwd.click",
                "dwd.consume",
                "dwd.interaction",
                "dwd.relation",
            ],
            "dimension_datasets": ["dim.item", "dim.user"],
            "key_checks": {
                "dwd.exposure.item_id": "dim.item.item_id",
                "dwd.click.item_id": "dim.item.item_id",
                "dwd.consume.item_id": "dim.item.item_id",
                "dwd.interaction.item_id": "dim.item.item_id",
                "dwd.relation.follow.target_user_id": "dim.user.user_id",
            },
            "failure_measure": "各事实表无法解析的 distinct 业务键数量之和",
        },
    ),
    GateSemanticDefinition(
        gate_id="IV-2-01",
        gate_version="gate-v2",
        name="DWS 漏斗事实守恒",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#dwsConservation",
        primary_dataset_id="dws.funnel_hourly",
        affected_dataset_ids=("dws.funnel_hourly",),
        meaning="确认漏斗中的曝光、点击、消费和互动总量分别等于对应 DWD 事实总量。",
        semantic_type_id="aggregate_conservation_check",
        semantic_type_version="1",
        slots={
            "upstream_datasets": [
                "dwd.exposure",
                "dwd.click",
                "dwd.consume",
                "dwd.interaction",
            ],
            "aggregate_dataset_id": "dws.funnel_hourly",
            "measure_mapping": {
                "exposure_cnt": "dwd.exposure 行数",
                "click_cnt": "dwd.click 行数",
                "consume_cnt": "dwd.consume 行数",
                "interact_cnt": "dwd.interaction 行数",
            },
            "equality_rule": "每个聚合字段的目标日总和分别等于对应 DWD 表目标日行数",
        },
    ),
    GateSemanticDefinition(
        gate_id="IV-2-03",
        gate_version="gate-v2",
        name="作者曝光聚合守恒",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#dwsConservation",
        primary_dataset_id="dws.author_daily",
        affected_dataset_ids=("dws.author_daily",),
        meaning="确认作者日表的曝光总量等于 DWD 曝光事实总量。",
        semantic_type_id="aggregate_conservation_check",
        semantic_type_version="1",
        slots={
            "upstream_datasets": ["dwd.exposure"],
            "aggregate_dataset_id": "dws.author_daily",
            "measure_mapping": {"exposure_cnt": "dwd.exposure 行数"},
            "equality_rule": "目标日 author_daily.exposure_cnt 总和等于 DWD 曝光行数",
        },
    ),
    GateSemanticDefinition(
        gate_id="RC-2-01",
        gate_version="gate-v2",
        name="归因结果与生成器真值对账",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#reconcileChecks",
        primary_dataset_id="verify.attribution",
        affected_dataset_ids=("verify.attribution",),
        meaning="将 DWD 重建的互动与关注来源和独立 groundtruth 按 event_id、类型、渠道及来源内容对账。",
        semantic_type_id="source_reconciliation_check",
        semantic_type_version="1",
        slots={
            "candidate_dataset_id": "verify.attribution",
            "reference_dataset_id": "ods.groundtruth",
            "join_keys": ["event_id", "conversion_type"],
            "comparison_fields": ["channel", "item_id"],
            "acceptance_rule": (
                "精确率 >= 0.99 且 missing_cnt = 0 为 pass；"
                "精确率 >= 0.99 且召回率 >= 0.999 但存在缺失为 "
                "pass_with_limitations/G2；否则 blocked/G0"
            ),
            "limitation_semantics": "高精确率但召回不足表示 truth 中存在数仓未接住的转化。",
        },
        specific_limitations=("truth 左连接 DWD，missing_cnt 记录 truth 有而 DWD 未命中的转化。",),
    ),
    GateSemanticDefinition(
        gate_id="RC-2-02",
        gate_version="gate-v2",
        name="流批热度同锚点对账",
        algorithm_ref="src/main/scala/com/hub/verify/GateRunner.scala#reconcileChecks",
        primary_dataset_id="verify.heat",
        affected_dataset_ids=("verify.heat",),
        meaning="用流侧最新热度快照与基于完整 ODS 的批侧同锚点重算比较相对差。",
        semantic_type_id="source_reconciliation_check",
        semantic_type_version="1",
        slots={
            "candidate_dataset_id": "verify.heat",
            "reference_dataset_id": "ods.events",
            "join_keys": ["item_id", "window_minutes", "computed_at"],
            "comparison_fields": ["heat_stream", "heat_batch", "rel_diff"],
            "acceptance_rule": (
                "最大 rel_diff <= 1e-9 且无 null 为 pass；"
                "无快照、无对账行、null 或超阈值为 "
                "pass_with_limitations/G3"
            ),
            "limitation_semantics": (
                "当前流代码无 Spark watermark；快照生成后到达的迟到事件会使"
                "批侧补到更多输入，非零差异不自动等于公式错误。"
            ),
        },
        specific_limitations=("RC-2-02 超阈值不阻断批侧结果。",),
    ),
)


CRT_GATE_V2_SEMANTIC_CATALOG = SemanticCatalogDefinition(
    semantic_types=_SEMANTIC_TYPES,
    semantic_type_versions=_SEMANTIC_TYPE_VERSIONS,
    gates=_GATES,
)


def current_gate_ids() -> tuple[str, ...]:
    """Return the Gate IDs that must be represented by the current catalog."""

    return tuple(gate.gate_id for gate in CRT_GATE_V2_SEMANTIC_CATALOG.gates)
