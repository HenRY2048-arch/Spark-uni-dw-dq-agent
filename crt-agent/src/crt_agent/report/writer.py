"""把报告内容写成 JSON 和 Markdown。"""

from __future__ import annotations

import dataclasses
import json
import os
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from crt_agent.persistence.object_store import ObjectStore


@dataclass(frozen=True)
class ReportSection:
    """报告中的一个章节，可以放文字、列表或表格。"""

    title: str
    body: str | None = None
    items: Sequence[str] = field(default_factory=tuple)
    table_columns: Sequence[str] = field(default_factory=tuple)
    table_rows: Sequence[Sequence[object]] = field(default_factory=tuple)


@dataclass(frozen=True)
class ReportPaths:
    """写完后得到的 JSON 和 Markdown 文件路径。"""

    json_path: Path
    markdown_path: Path


def render_markdown(
    *,
    title: str,
    metadata: Mapping[str, object] | None = None,
    sections: Sequence[ReportSection] = (),
) -> str:
    """把标题、元数据和章节排成 Markdown 文本。"""
    lines = [f"# {_escape(title)}", ""]
    if metadata:
        lines.extend(["## Metadata", ""])
        for key, value in metadata.items():
            lines.append(f"- **{_escape(str(key))}:** {_escape(str(value))}")
        lines.append("")

    for section in sections:
        lines.extend([f"## {_escape(section.title)}", ""])
        if section.body:
            lines.extend([section.body, ""])
        if section.items:
            lines.extend(f"- {_escape(item)}" for item in section.items)
            lines.append("")
        if section.table_columns:
            lines.append("| " + " | ".join(_escape(str(c)) for c in section.table_columns) + " |")
            lines.append("|" + "|".join("---" for _ in section.table_columns) + "|")
            for row in section.table_rows:
                cells = [_escape(str(cell)) for cell in row]
                lines.append("| " + " | ".join(cells) + " |")
            lines.append("")
    return "\n".join(lines).rstrip() + "\n"


async def write_report_bundle(
    *,
    report: Mapping[str, Any],
    output_dir: str | Path,
    stem: str,
    title: str,
    metadata: Mapping[str, object] | None = None,
    sections: Sequence[ReportSection] = (),
    object_store: ObjectStore | None = None,
    object_prefix: str | None = None,
) -> ReportPaths:
    """同时写本地 JSON/Markdown；需要时再复制一份到 S3。"""
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    json_path = directory / f"{stem}.json"
    markdown_path = directory / f"{stem}.md"

    json_text = (
        json.dumps(
            _jsonable(report),
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )
    markdown_text = render_markdown(
        title=title,
        metadata=metadata,
        sections=sections,
    )

    _atomic_write_text(json_path, json_text)
    _atomic_write_text(markdown_path, markdown_text)

    if object_store is not None:
        prefix = (object_prefix or "").strip("/")
        key_prefix = f"{prefix}/" if prefix else ""
        await object_store.put_text(
            f"{key_prefix}{stem}.json",
            json_text,
            content_type="application/json; charset=utf-8",
        )
        await object_store.put_text(
            f"{key_prefix}{stem}.md",
            markdown_text,
            content_type="text/markdown; charset=utf-8",
        )

    return ReportPaths(json_path=json_path, markdown_path=markdown_path)


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except Exception:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _jsonable(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return _jsonable(value.model_dump(mode="json"))
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return _jsonable(dataclasses.asdict(value))
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_jsonable(item) for item in value]
    if isinstance(value, Path):
        return str(value)
    return value


def _escape(value: object) -> str:
    return str(value).replace("\\", "\\\\").replace("|", "\\|").replace("\n", " ")
