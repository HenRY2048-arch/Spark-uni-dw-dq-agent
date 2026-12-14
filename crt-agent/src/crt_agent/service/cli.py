"""CRT Agent 命令行入口。"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Coroutine
from datetime import date
from pathlib import Path
from typing import Annotated, TypeVar

import typer
from rich.console import Console
from rich.table import Table

from crt_agent import __version__
from crt_agent.analysis import SkillRegistry
from crt_agent.catalog import (
    CRT_GATE_V2_SEMANTIC_CATALOG,
    SemanticRepository,
    import_semantic_catalog,
    load_planned_lineage,
    validate_catalog_against_lineage,
)
from crt_agent.catalog.semantic_export import (
    export_semantic_catalog,
    render_semantic_catalog_markdown,
)
from crt_agent.config import get_settings
from crt_agent.contracts.models import AgentCase, AgentRunReport, FactSheet
from crt_agent.evidence.models import QualityWindow
from crt_agent.evidence.store import SeaweedEvidenceStore
from crt_agent.logging import configure_logging
from crt_agent.memory import (
    HistoryMemoryStore,
    HistoryMemoryTool,
)
from crt_agent.persistence import build_database, build_object_store
from crt_agent.persistence.agent_repository import (
    AgentEvidenceRepository,
    AgentReportRepository,
    AgentRunRepository,
)
from crt_agent.providers.probe import CubeQuery, CubeQueryResult, build_cube_client
from crt_agent.providers.runtime.generator_manifest import GeneratorManifestReader
from crt_agent.service.runtime import cancel_run, pause_run, resume_run, run_case
from crt_agent.workflow import CrtAgentState

app = typer.Typer(
    name="crt-agent",
    help="Read-only diagnostic agent for the Community Real Time warehouse.",
    no_args_is_help=True,
)
console = Console()
semantic_app = typer.Typer(help="Versioned Gate semantic catalog operations.")
memory_app = typer.Typer(help="Reviewed historical case memory operations.")
app.add_typer(semantic_app, name="semantic")
app.add_typer(memory_app, name="memory")
CRT_AGENT_BANNER = """\
█████ █████ █████ ░░░░░ ░███░ ░████ █████ █░░░█ █████
█▓▓▓▓ █▓▓▓█ ▓████ ░░░░░ █▓▓▓█ █▓▓▓░ █▓▓▓░ █▓░░█ ▓████
█▒▒░░ █▓▓▓█ ░█▓█░ ░░░░░ █▓░▓█ █░░░░ █░░░░ ██▓░█ ░█▓█░
█░░░░ ████░ ░░█░░ █████ █████ █░███ ████░ █▓█░█ ░░█░░
█▒▒░░ █▓▓█░ ░░█░░ ░░░░░ █▓░▓█ █░░▓█ █░░░░ █░▓██ ░░█░░
█▓▓▓▓ █▓░▓█ ░░█░░ ░░░░░ █▓░▓█ █▓▓▓█ █▓▓▓░ █░░▓█ ░░█░░
█████ █░░▓█ ░░█░░ ░░░░░ █▓░▓█ ░███░ █████ █░░░█ ░░█░░"""
_T = TypeVar("_T")


@app.callback()
def main(
    log_level: Annotated[
        str | None,
        typer.Option("--log-level", help="Override the configured log level."),
    ] = None,
) -> None:
    """设置日志级别。"""
    settings = get_settings()
    configure_logging(log_level or settings.log_level)


@app.command()
def version() -> None:
    """显示 CRT Agent 版本。"""
    console.print(__version__)


@app.command("config")
def show_config() -> None:
    """显示配置；密码和 API Key 不会显示。"""
    console.print_json(json.dumps(get_settings().safe_summary(), ensure_ascii=False))


@app.command("generator-manifest")
def show_generator_manifest(
    path: Annotated[Path, typer.Argument(help="Generator run manifest JSON path.")],
) -> None:
    """读取并显示 Generator 的一次运行清单。"""
    import asyncio

    payload = asyncio.run(GeneratorManifestReader().read(path))
    console.print_json(json.dumps(payload, ensure_ascii=False))


@app.command("cube-meta")
def show_cube_meta() -> None:
    """Show the Probe semantic surface exposed by Cube."""

    payload = _execute_async(_load_cube_meta())
    cubes = payload.get("cubes")
    cube_items = cubes if isinstance(cubes, list) else []
    values = {
        "cube_count": len(cube_items),
        "cubes": [
            cube.get("name")
            for cube in cube_items
            if isinstance(cube, dict) and isinstance(cube.get("name"), str)
        ],
    }
    console.print_json(json.dumps(values, ensure_ascii=False))


@app.command("cube-query")
def execute_cube_query(
    query_path: Annotated[Path, typer.Argument(help="CubeQuery JSON file.")],
) -> None:
    """Execute a bounded semantic Cube Query without accepting raw SQL."""

    query = CubeQuery.model_validate_json(query_path.read_text(encoding="utf-8"))
    result = _execute_async(_load_cube_query(query))
    console.print_json(
        json.dumps(
            {
                "row_count": len(result.rows),
                "rows": result.rows,
                "query": result.query.model_dump(mode="json"),
                "raw_ref": result.raw_ref,
            },
            ensure_ascii=False,
            default=str,
        )
    )


@app.command("run")
def run_agent(
    gate_run_id: Annotated[str, typer.Option("--gate-run-id", help="Complete Gate run ID.")],
    target_dt: Annotated[date, typer.Option("--dt", help="Authoritative warehouse event date.")],
    run_id: Annotated[
        str | None,
        typer.Option("--run-id", help="Explicit persistent run ID; defaults to a UUID."),
    ] = None,
    pipeline_run_id: Annotated[
        str | None,
        typer.Option("--pipeline-run-id", help="CRT pipeline run ID used by observed lineage."),
    ] = None,
    airflow_dag_id: Annotated[
        str | None,
        typer.Option("--airflow-dag-id", help="Airflow DAG ID associated with the run."),
    ] = None,
    airflow_run_id: Annotated[
        str | None,
        typer.Option("--airflow-run-id", help="Airflow DAG run ID associated with the run."),
    ] = None,
    spark_application_id: Annotated[
        list[str] | None,
        typer.Option("--spark-application-id", help="Spark application ID; repeatable."),
    ] = None,
    generator_manifest_path: Annotated[
        Path | None,
        typer.Option("--generator-manifest-path", help="Generator run manifest JSON path."),
    ] = None,
    include_airflow_task_logs: Annotated[
        bool,
        typer.Option("--include-airflow-task-logs", help="Include bounded failed-task logs."),
    ] = False,
    stream_window_json: Annotated[
        Path | None,
        typer.Option("--stream-window-json", help="JSON array of QualityWindow objects."),
    ] = None,
    focus_finding_id: Annotated[
        list[str] | None,
        typer.Option("--focus-finding-id", help="Limit analysis to a Gate finding; repeatable."),
    ] = None,
    requested_by: Annotated[
        str,
        typer.Option("--requested-by", help="Requester recorded on the Agent Case."),
    ] = "cli",
) -> None:
    """Create a Case and execute the complete persistent Agent graph."""

    _print_agent_banner()
    effective_run_id = run_id or f"run-{uuid.uuid4().hex[:16]}"
    case = AgentCase(
        trigger_type="gate_run",
        target_dt=target_dt,
        gate_run_id=gate_run_id,
        pipeline_run_id=pipeline_run_id or gate_run_id,
        airflow_dag_id=airflow_dag_id,
        airflow_run_id=airflow_run_id,
        spark_application_ids=tuple(spark_application_id or ()),
        generator_manifest_path=(
            str(generator_manifest_path.resolve()) if generator_manifest_path is not None else None
        ),
        include_airflow_task_logs=include_airflow_task_logs,
        stream_windows=_load_stream_windows(stream_window_json),
        focus_finding_ids=tuple(focus_finding_id or ()),
        requested_by=requested_by,
    )
    state = _execute_async(
        run_case(
            get_settings(),
            run_id=effective_run_id,
            case=case,
        )
    )
    _print_state_summary(state)


@app.command("skills")
def list_skills(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Skill root; defaults to CRT_AGENT_SKILLS_DIR."),
    ] = None,
) -> None:
    """列出目录中能找到的 Skill。"""
    registry = SkillRegistry.discover(root or get_settings().skills_dir)
    table = Table("name", "status", "description")
    for skill in registry.list():
        table.add_row(skill.name, skill.status, skill.description)
    console.print(table)


@semantic_app.command("check")
def check_semantics(
    lineage: Annotated[
        Path | None,
        typer.Option("--lineage", help="Planned lineage JSON path."),
    ] = None,
) -> None:
    """Validate the built-in Gate semantics against planned lineage."""

    settings = get_settings()
    artifact = load_planned_lineage(lineage or settings.planned_lineage_path)
    validate_catalog_against_lineage(CRT_GATE_V2_SEMANTIC_CATALOG, artifact)
    console.print(
        f"semantic catalog OK: {len(CRT_GATE_V2_SEMANTIC_CATALOG.gates)} Gates, "
        f"{len(CRT_GATE_V2_SEMANTIC_CATALOG.semantic_types)} types"
    )


@semantic_app.command("import")
def import_semantics(
    lineage: Annotated[
        Path | None,
        typer.Option("--lineage", help="Planned lineage JSON path."),
    ] = None,
) -> None:
    """Import datasets, Gate metadata and semantic instances into PostgreSQL."""

    settings = get_settings()
    artifact = load_planned_lineage(lineage or settings.planned_lineage_path)
    database = build_database(settings)
    try:
        with database.session() as session:
            summary = import_semantic_catalog(
                session,
                CRT_GATE_V2_SEMANTIC_CATALOG,
                artifact,
            )
    finally:
        database.dispose()
    console.print_json(json.dumps(summary.__dict__, ensure_ascii=False))


@semantic_app.command("status")
def semantic_status() -> None:
    """Show active Gate semantics currently available in PostgreSQL."""

    database = build_database(get_settings())
    try:
        with database.session() as session:
            semantics = SemanticRepository(session).list_active_gate_semantics()
    finally:
        database.dispose()

    table = Table("gate", "gate version", "semantic type", "type version", "meaning")
    for item in semantics:
        table.add_row(
            item.gate_id,
            item.gate_version,
            item.semantic_type_id,
            item.semantic_type_version,
            item.meaning,
        )
    console.print(table)
    if len(semantics) != len(CRT_GATE_V2_SEMANTIC_CATALOG.gates):
        console.print(
            "semantic catalog incomplete: "
            f"active={len(semantics)}, expected={len(CRT_GATE_V2_SEMANTIC_CATALOG.gates)}"
        )
        raise typer.Exit(code=1)


@semantic_app.command("export")
def export_semantics(
    output_dir: Annotated[
        Path,
        typer.Option("--output-dir", help="Directory for Markdown and JSON exports."),
    ] = Path("local/semantic_catalog"),
) -> None:
    """Export the complete imported catalog for human acceptance."""

    database = build_database(get_settings())
    try:
        with database.session() as session:
            payload = export_semantic_catalog(session)
    finally:
        database.dispose()

    output_dir.mkdir(parents=True, exist_ok=True)
    markdown_path = output_dir / "semantic_catalog.md"
    json_path = output_dir / "semantic_catalog.json"
    markdown_path.write_text(
        render_semantic_catalog_markdown(payload),
        encoding="utf-8",
    )
    json_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    console.print(f"markdown: {markdown_path.resolve()}")
    console.print(f"json: {json_path.resolve()}")


@app.command("status")
def show_run_status(
    run_id: Annotated[str, typer.Argument(help="Persistent Agent run ID.")],
) -> None:
    """Show the persisted status of an Agent run."""

    database = build_database(get_settings())
    try:
        with database.session() as session:
            run = AgentRunRepository(session).get(run_id)
            if run is None:
                raise typer.BadParameter(f"unknown Agent run: {run_id}")
            values = {
                "run_id": run.run_id,
                "case_id": run.case_id,
                "status": run.status,
                "current_node": run.current_node,
                "bundle_id": run.bundle_id,
                "report_id": run.report_id,
                "error_message": run.error_message,
                "started_at": run.started_at,
                "finished_at": run.finished_at,
            }
    finally:
        database.dispose()
    console.print_json(json.dumps(values, ensure_ascii=False, default=str))


@memory_app.command("sync")
def sync_history_cases(
    path: Annotated[
        Path | None,
        typer.Argument(help="Report JSON or directory containing run reports."),
    ] = None,
) -> None:
    """Project completed local reports into candidate history records."""

    settings = get_settings()
    root = path or settings.report_output_dir
    reports = sorted(root.rglob("report.json")) if root.is_dir() else [root]
    if not reports:
        raise typer.BadParameter(f"no report.json found under {root}")
    history = HistoryMemoryStore(settings.history_memory_path)
    evidence_store = SeaweedEvidenceStore(build_object_store(settings))

    async def project_all() -> list[dict[str, object]]:
        projected: list[dict[str, object]] = []
        for report_path in reports:
            report = AgentRunReport.model_validate_json(report_path.read_text(encoding="utf-8"))
            bundle = await evidence_store.load(report.bundle_id)
            summary = history.project_report(
                report,
                bundle,
                report_json_ref=str(report_path.resolve()),
                source_run_id=report_path.parent.name,
            )
            projected.append(
                {
                    "history_case_id": summary.history_case_id,
                    "source_case_id": summary.source_case_id,
                    "status": summary.resolution_status,
                }
            )
        return projected

    console.print_json(json.dumps(_execute_async(project_all()), ensure_ascii=False, default=str))


@memory_app.command("list")
def list_history_cases(
    limit: Annotated[int, typer.Option("--limit", min=1, max=500)] = 50,
) -> None:
    """List candidate and reviewed historical cases."""

    store = HistoryMemoryStore(get_settings().history_memory_path)
    console.print_json(
        json.dumps(
            [item.model_dump(mode="json") for item in store.list_cases(limit=limit)],
            ensure_ascii=False,
            default=str,
        )
    )


@memory_app.command("review")
def review_history_case(
    history_case_id: Annotated[str, typer.Argument(help="Persistent history case ID.")],
    status: Annotated[
        str,
        typer.Option(
            "--status",
            help="reviewed|root_cause_confirmed|fix_verified|rejected|superseded",
        ),
    ],
    reviewer: Annotated[str, typer.Option("--reviewer")],
    summary: Annotated[str, typer.Option("--summary")] = "",
    root_cause: Annotated[str | None, typer.Option("--root-cause")] = None,
    useful_check: Annotated[
        list[str] | None,
        typer.Option("--useful-check", help="Reviewed read-only check; repeatable."),
    ] = None,
    eliminated_hypothesis: Annotated[
        list[str] | None,
        typer.Option(
            "--eliminated-hypothesis",
            help="Hypothesis excluded by reviewed evidence; repeatable.",
        ),
    ] = None,
) -> None:
    """Apply a human review decision to one candidate history case."""

    store = HistoryMemoryStore(get_settings().history_memory_path)
    summary_record = store.review(
        history_case_id,
        status=status,  # type: ignore[arg-type]
        reviewer=reviewer,
        summary=summary,
        root_cause=root_cause,
        useful_checks=tuple(useful_check or ()),
        eliminated_hypotheses=tuple(eliminated_hypothesis or ()),
    )
    console.print_json(
        json.dumps(summary_record.model_dump(mode="json"), ensure_ascii=False, default=str)
    )


@memory_app.command("search")
def search_history_cases(
    query: Annotated[str, typer.Argument(help="Textual diagnostic intent.")],
    gate_id: Annotated[
        list[str] | None,
        typer.Option("--gate-id", help="Gate filter; repeatable."),
    ] = None,
    fact_type: Annotated[
        list[str] | None,
        typer.Option("--fact-type", help="Fact type filter; repeatable."),
    ] = None,
    max_cases: Annotated[int, typer.Option("--max-cases", min=1, max=3)] = 3,
) -> None:
    """Search reviewed memory without invoking an LLM."""

    store = HistoryMemoryStore(get_settings().history_memory_path)
    dummy_case = AgentCase(
        case_id="cli-history-search",
        trigger_type="manual",
        target_dt=date(1970, 1, 1),
        gate_run_id="manual",
    )
    tool = HistoryMemoryTool(store)
    result = tool.search(
        {
            "query": query,
            "gate_ids": list(gate_id or ()),
            "fact_types": list(fact_type or ()),
            "max_cases": max_cases,
        },
        case=dummy_case,
        fact_sheet=FactSheet(),
        contract_hash=None,
        using_run_id="cli-history-search",
    )
    console.print_json(json.dumps(result, ensure_ascii=False, default=str))


@memory_app.command("usage")
def show_history_usage(
    run_id: Annotated[str, typer.Argument(help="Agent run ID.")],
) -> None:
    """Show every history-tool call made by one Agent run."""

    store = HistoryMemoryStore(get_settings().history_memory_path)
    console.print_json(
        json.dumps(
            [item.model_dump(mode="json") for item in store.list_usage(run_id)],
            ensure_ascii=False,
            default=str,
        )
    )


@app.command("resume")
def resume_agent(
    run_id: Annotated[str, typer.Argument(help="Persistent Agent run ID.")],
    probe_decision: Annotated[
        str | None,
        typer.Option(
            "--probe-decision",
            help="Cube Probe approval decision: approve|reject|regenerate.",
        ),
    ] = None,
    reason: Annotated[
        str,
        typer.Option("--reason", help="Approval or resume reason."),
    ] = "",
) -> None:
    """Resume an incomplete Agent run from its PostgreSQL checkpoint."""

    _print_agent_banner()
    state = _execute_async(
        resume_run(
            get_settings(),
            run_id=run_id,
            probe_decision=probe_decision,
            reason=reason,
        )
    )
    _print_state_summary(state)


@app.command("pause")
def pause_agent(
    run_id: Annotated[str, typer.Argument(help="Persistent Agent run ID.")],
    reason: Annotated[
        str,
        typer.Option("--reason", help="Human-readable pause reason."),
    ] = "paused by CLI",
) -> None:
    """Request a cooperative pause at the next node boundary."""

    state = _execute_async(
        pause_run(
            get_settings(),
            run_id=run_id,
            reason=reason,
        )
    )
    _print_state_summary(state)


@app.command("cancel")
def cancel_agent(
    run_id: Annotated[str, typer.Argument(help="Persistent Agent run ID.")],
    reason: Annotated[
        str,
        typer.Option("--reason", help="Human-readable cancellation reason."),
    ] = "cancelled by CLI",
) -> None:
    """Cancel an incomplete Agent run without deleting its evidence."""

    state = _execute_async(
        cancel_run(
            get_settings(),
            run_id=run_id,
            reason=reason,
        )
    )
    if state is None:
        console.print(f"run {run_id} cancelled (no checkpoint found)")
        return
    _print_state_summary(state)


@app.command("inspect")
def inspect_run(
    run_id: Annotated[str, typer.Argument(help="Persistent Agent run ID.")],
) -> None:
    """Inspect persisted run, evidence index and report metadata."""

    database = build_database(get_settings())
    try:
        with database.session() as session:
            run = AgentRunRepository(session).get(run_id)
            if run is None:
                raise typer.BadParameter(f"unknown Agent run: {run_id}")
            report = AgentReportRepository(session).latest_for_run(run_id)
            evidence_count = (
                AgentEvidenceRepository(session).count_for_bundle(run.bundle_id)
                if run.bundle_id is not None
                else 0
            )
            values = {
                "run": {
                    "run_id": run.run_id,
                    "case_id": run.case_id,
                    "status": run.status,
                    "current_node": run.current_node,
                    "bundle_id": run.bundle_id,
                    "error_message": run.error_message,
                },
                "evidence_indexed": evidence_count,
                "report": None
                if report is None
                else {
                    "report_id": report.report_id,
                    "report_type": report.report_type,
                    "authority": report.authority,
                    "json_ref": report.json_ref,
                    "markdown_ref": report.markdown_ref,
                    "generated_at": report.generated_at,
                },
            }
    finally:
        database.dispose()
    console.print_json(json.dumps(values, ensure_ascii=False, default=str))


def _execute_async(awaitable: Coroutine[object, object, _T]) -> _T:
    """Run one service coroutine from Typer and normalize expected failures."""

    try:
        return asyncio.run(awaitable)
    except Exception as exc:
        console.print(f"CRT Agent failed: {type(exc).__name__}: {exc}")
        raise typer.Exit(code=1) from exc


def _print_agent_banner() -> None:
    """Print the monochrome Agent signature when execution starts."""

    console.print(
        CRT_AGENT_BANNER,
        style="grey70",
        highlight=False,
        markup=False,
        soft_wrap=True,
    )


def _print_state_summary(state: CrtAgentState) -> None:
    report = state.report.draft
    values = {
        "run_id": state.run_id,
        "case_id": None if state.case is None else state.case.case_id,
        "status": state.control.status,
        "current_node": state.control.current_node,
        "last_completed_node": state.control.last_completed_node,
        "bundle_id": state.evidence.current_bundle_id,
        "report_id": None if report is None else report.report_id,
        "report_type": None if report is None else report.report_type,
        "authority": None if report is None else report.authority,
        "json_ref": state.report.json_ref,
        "markdown_ref": state.report.markdown_ref,
    }
    console.print_json(json.dumps(values, ensure_ascii=False, default=str))


def _load_stream_windows(path: Path | None) -> tuple[QualityWindow, ...]:
    if path is None:
        return ()
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        raise ValueError("stream-window JSON 必须是 QualityWindow 数组")
    return tuple(QualityWindow.model_validate(item) for item in payload)


async def _load_cube_meta() -> dict[str, object]:
    client = build_cube_client(get_settings())
    if client is None:
        raise ValueError("未配置 CRT_AGENT_CUBE_BASE_URL/CUBE_API_SECRET")
    try:
        return await client.meta()
    finally:
        await client.close()


async def _load_cube_query(query: CubeQuery) -> CubeQueryResult:
    client = build_cube_client(get_settings())
    if client is None:
        raise ValueError("未配置 CRT_AGENT_CUBE_BASE_URL/CUBE_API_SECRET")
    try:
        return await client.load(query)
    finally:
        await client.close()
