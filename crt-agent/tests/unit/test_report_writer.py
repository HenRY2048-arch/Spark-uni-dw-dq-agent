from __future__ import annotations

import json
from pathlib import Path

from crt_agent.report.writer import ReportSection, render_markdown, write_report_bundle


class FakeObjectStore:
    def __init__(self) -> None:
        self.objects: dict[str, str] = {}

    async def put_text(
        self,
        key: str,
        body: str,
        *,
        content_type: str = "text/plain",
    ) -> str:
        self.objects[key] = body
        return key


def test_markdown_escape_and_table():
    text = render_markdown(
        title="Gate report",
        metadata={"run": "gate-1"},
        sections=[
            ReportSection(
                title="Facts",
                items=["a|b"],
                table_columns=("gate", "status"),
                table_rows=(("IV-1-03", "blocked"),),
            )
        ],
    )
    assert "a\\|b" in text
    assert "| IV-1-03 | blocked |" in text


async def test_report_bundle_writes_local_and_remote(tmp_path: Path):
    store = FakeObjectStore()
    paths = await write_report_bundle(
        report={"value": Path("/tmp/example")},
        output_dir=tmp_path,
        stem="report",
        title="Report",
        object_store=store,  # type: ignore[arg-type]
        object_prefix="runs/case-1",
    )
    assert json.loads(paths.json_path.read_text()) == {"value": "/tmp/example"}
    assert paths.markdown_path.read_text().startswith("# Report")
    assert "runs/case-1/report.json" in store.objects
