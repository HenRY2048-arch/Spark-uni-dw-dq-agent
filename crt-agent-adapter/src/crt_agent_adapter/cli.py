"""CLI for the additive external-warehouse adapter."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Coroutine
from datetime import date
from pathlib import Path
from typing import Annotated, TypeVar

import typer
from crt_agent.config import get_settings

from .compiler import compile_profile, install_semantics
from .loader import ProfileLoader
from .runner import resume_external_case, run_external_case

app = typer.Typer(
    name="crt-adapter",
    help="Expose an external warehouse to the unchanged CRT Agent kernel.",
    no_args_is_help=True,
)
_T = TypeVar("_T")


@app.command("validate")
def validate_profile(
    profile: Annotated[Path, typer.Argument(help="Profile directory or profile.yaml.")],
) -> None:
    """Validate a profile and generate planned lineage/manifest artifacts."""

    try:
        loaded = ProfileLoader.load(profile)
        compiled = compile_profile(loaded)
        _print_json(
            {
                "profile_id": loaded.profile.profile_id,
                "warehouse_kind": loaded.profile.warehouse.kind.value,
                "datasets": list(compiled.datasets.dataset_ids),
                "gates": [gate.gate_id for gate in compiled.semantic_catalog.gates],
                "metrics": [metric.metric_id for metric in loaded.metric_specs()],
                "planned_lineage": str(compiled.planned_lineage_path),
                "manifest": str(compiled.manifest_path),
            }
        )
    except Exception as exc:
        _fail(exc)


@app.command("install-semantics")
def install_profile_semantics(
    profile: Annotated[Path, typer.Argument(help="Profile directory or profile.yaml.")],
) -> None:
    """Compile and import external Gate semantics into CRT Agent PostgreSQL."""

    try:
        loaded = ProfileLoader.load(profile)
        compiled = compile_profile(loaded)
        count = install_semantics(compiled, get_settings())
        _print_json({"installed_gate_semantics": count})
    except Exception as exc:
        _fail(exc)


@app.command("inspect")
def inspect_profile(
    profile: Annotated[Path, typer.Argument(help="Profile directory or profile.yaml.")],
) -> None:
    """Inspect the resolved profile without connecting to the external warehouse."""

    try:
        loaded = ProfileLoader.load(profile)
        _print_json(loaded.profile.model_dump(mode="json"))
    except Exception as exc:
        _fail(exc)


@app.command("run")
def run_profile(
    profile: Annotated[Path, typer.Argument(help="Profile directory or profile.yaml.")],
    gate_run_id: Annotated[str, typer.Option("--gate-run-id")],
    target_dt: Annotated[date, typer.Option("--dt")],
    run_id: Annotated[str | None, typer.Option("--run-id")] = None,
    pipeline_run_id: Annotated[str | None, typer.Option("--pipeline-run-id")] = None,
    airflow_dag_id: Annotated[str | None, typer.Option("--airflow-dag-id")] = None,
    airflow_run_id: Annotated[str | None, typer.Option("--airflow-run-id")] = None,
    spark_application_id: Annotated[
        list[str] | None,
        typer.Option("--spark-application-id"),
    ] = None,
    generator_manifest_path: Annotated[
        Path | None,
        typer.Option("--generator-manifest-path"),
    ] = None,
    include_airflow_task_logs: Annotated[
        bool,
        typer.Option("--include-airflow-task-logs"),
    ] = False,
    requested_by: Annotated[str, typer.Option("--requested-by")] = "crt-adapter",
) -> None:
    """Execute the unchanged CRT Agent graph with an external Profile."""

    effective_run_id = run_id or f"adapter-run-{uuid.uuid4().hex[:16]}"
    state = _execute_async(
        run_external_case(
            profile_path=str(profile),
            settings=get_settings(),
            run_id=effective_run_id,
            gate_run_id=gate_run_id,
            target_dt=target_dt,
            pipeline_run_id=pipeline_run_id,
            airflow_dag_id=airflow_dag_id,
            airflow_run_id=airflow_run_id,
            spark_application_ids=tuple(spark_application_id or ()),
            generator_manifest_path=(
                str(generator_manifest_path.resolve())
                if generator_manifest_path is not None
                else None
            ),
            include_airflow_task_logs=include_airflow_task_logs,
            requested_by=requested_by,
        )
    )
    _print_state(state)


@app.command("resume")
def resume_profile(
    profile: Annotated[Path, typer.Argument(help="Profile directory or profile.yaml.")],
    run_id: Annotated[str, typer.Argument(help="Persistent adapter run ID.")],
    probe_decision: Annotated[
        str | None,
        typer.Option(
            "--probe-decision",
            help="Cube Probe approval decision: approve|reject|regenerate.",
        ),
    ] = None,
    reason: Annotated[str, typer.Option("--reason")] = "",
) -> None:
    """Resume a checkpointed adapter run through the same CRT Agent graph."""

    state = _execute_async(
        resume_external_case(
            profile_path=str(profile),
            settings=get_settings(),
            run_id=run_id,
            probe_decision=probe_decision,
            reason=reason,
        )
    )
    _print_state(state)


def _execute_async(awaitable: Coroutine[object, object, _T]) -> _T:
    try:
        return asyncio.run(awaitable)
    except Exception as exc:
        _fail(exc)
        raise AssertionError("unreachable") from exc


def _print_state(state: object) -> None:
    control = getattr(state, "control", None)
    evidence = getattr(state, "evidence", None)
    report_state = getattr(state, "report", None)
    report = None if report_state is None else report_state.draft
    _print_json(
        {
            "run_id": getattr(state, "run_id", None),
            "status": None if control is None else control.status,
            "current_node": None if control is None else control.current_node,
            "bundle_id": None if evidence is None else evidence.current_bundle_id,
            "report_type": None if report is None else report.report_type,
            "authority": None if report is None else report.authority,
        }
    )


def _print_json(payload: object) -> None:
    typer.echo(json.dumps(payload, ensure_ascii=False, indent=2, default=str, sort_keys=True))


def _fail(exc: Exception) -> None:
    typer.echo(f"CRT adapter failed: {type(exc).__name__}: {exc}", err=True)
    raise typer.Exit(code=1)


if __name__ == "__main__":
    app()
