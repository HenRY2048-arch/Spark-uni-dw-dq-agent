"""Export the imported semantic catalog for human review."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from .models import SemanticTypeRecord, SemanticTypeVersionRecord
from .semantic_repository import SemanticRepository


def export_semantic_catalog(session: Session) -> dict[str, Any]:
    """Build a database-backed export of semantic types and Gate instances."""

    semantic_types = list(
        session.scalars(
            select(SemanticTypeRecord)
            .options(
                selectinload(SemanticTypeRecord.versions).selectinload(
                    SemanticTypeVersionRecord.instances
                )
            )
            .order_by(SemanticTypeRecord.semantic_type_id)
        )
    )
    gates = SemanticRepository(session).list_active_gate_semantics()
    return {
        "schema_version": "crt-gate-semantic-export-v1",
        "generated_at": datetime.now(UTC).isoformat(),
        "semantic_types": [
            {
                "semantic_type_id": semantic_type.semantic_type_id,
                "name": semantic_type.name,
                "description": semantic_type.description,
                "current_version": semantic_type.current_version,
                "versions": [
                    {
                        "version": version.version,
                        "slot_schema": version.slot_schema,
                        "status_semantics": version.status_semantics,
                        "known_limitations": version.known_limitations,
                        "required_evidence": version.required_evidence,
                        "allowed_probe_ids": version.allowed_probe_ids,
                        "forbidden_inferences": version.forbidden_inferences,
                        "active": version.active,
                    }
                    for version in sorted(
                        semantic_type.versions,
                        key=lambda item: item.version,
                    )
                ],
            }
            for semantic_type in semantic_types
        ],
        "gates": [gate.model_dump(mode="json") for gate in gates],
    }


def render_semantic_catalog_markdown(payload: dict[str, Any]) -> str:
    """Render a complete Chinese-review-friendly semantic catalog."""

    lines = [
        "# CRT Gate v2 语义目录",
        "",
        f"- 导出时间：{payload['generated_at']}",
        f"- Schema：{payload['schema_version']}",
        "",
        "> 机器标识、槽位键、状态枚举和算法引用保持英文；业务释义使用中文。",
        "",
        "## 语义类型",
        "",
    ]
    for semantic_type in payload["semantic_types"]:
        lines.extend(
            [
                f"### `{semantic_type['semantic_type_id']}`",
                "",
                f"- 中文名称：{semantic_type['name']}",
                f"- 通用说明：{semantic_type['description']}",
                f"- 当前版本：`{semantic_type['current_version']}`",
                "",
            ]
        )
        for version in semantic_type["versions"]:
            lines.extend(
                [
                    f"#### 版本 `{version['version']}`",
                    "",
                    "槽位定义：",
                    "",
                    "| 槽位 | 类型 | 必填 | 说明 |",
                    "|---|---|---|---|",
                ]
            )
            for slot_name, slot in version["slot_schema"].items():
                required = "是" if slot.get("required", True) else "否"
                lines.append(
                    f"| `{slot_name}` | `{slot.get('value_type')}` | {required} | "
                    f"{_cell(slot.get('description', ''))} |"
                )
            lines.extend(["", "状态语义：", ""])
            for status, meaning in version["status_semantics"].items():
                lines.append(f"- `{status}`：{meaning}")
            _append_string_list(lines, "通用限制", version["known_limitations"])
            _append_string_list(lines, "必需证据", version["required_evidence"])
            _append_string_list(lines, "允许 Probe", version["allowed_probe_ids"])
            _append_string_list(
                lines,
                "禁止推断",
                version["forbidden_inferences"],
            )
            lines.append("")

    lines.extend(["## Gate 语义实例", ""])
    for gate in payload["gates"]:
        lines.extend(
            [
                f"### `{gate['gate_id']}`",
                "",
                f"- 中文含义：{gate['meaning']}",
                f"- Gate 版本：`{gate['gate_version']}`",
                f"- 语义类型：`{gate['semantic_type_id']}`",
                f"- 语义类型版本：`{gate['semantic_type_version']}`",
                f"- Scala 算法引用：`{gate['algorithm_ref']}`",
                "",
                "槽位值：",
                "",
                "```json",
                json.dumps(gate["slots"], ensure_ascii=False, indent=2, sort_keys=True),
                "```",
                "",
                "组合后的状态语义：",
                "",
            ]
        )
        for status, meaning in gate["status_semantics"].items():
            lines.append(f"- `{status}`：{meaning}")
        _append_string_list(lines, "已知限制", gate["known_limitations"])
        _append_string_list(lines, "必需证据", gate["required_evidence"])
        _append_string_list(lines, "允许 Probe", gate["allowed_probe_ids"])
        _append_string_list(lines, "禁止推断", gate["forbidden_inferences"])
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def _append_string_list(
    lines: list[str],
    title: str,
    values: list[str],
) -> None:
    if not values:
        lines.extend(["", f"{title}：无", ""])
        return
    lines.extend(["", f"{title}：", ""])
    lines.extend(f"- {value}" for value in values)


def _cell(value: object) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")
