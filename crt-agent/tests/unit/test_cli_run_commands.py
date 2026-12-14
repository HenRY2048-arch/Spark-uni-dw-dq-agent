from __future__ import annotations

from datetime import date
from typing import Any

from typer.testing import CliRunner

import crt_agent.service.cli as cli
from crt_agent.contracts.models import AgentCase
from crt_agent.providers.probe import CubeQuery, CubeQueryResult
from crt_agent.workflow import CrtAgentState


def test_run_command_builds_case_and_invokes_service(monkeypatch: Any, tmp_path: Any) -> None:
    captured: dict[str, object] = {}
    stream_windows = tmp_path / "windows.json"
    stream_windows.write_text(
        (
            '[{"name":"heat-1h","start":"2026-12-09T00:00:00+00:00",'
            '"end":"2026-12-09T01:00:00+00:00"}]'
        ),
        encoding="utf-8",
    )

    async def fake_run_case(
        settings: object,
        *,
        run_id: str,
        case: AgentCase,
    ) -> CrtAgentState:
        captured.update(settings=settings, run_id=run_id, case=case)
        state = CrtAgentState.initial(run_id=run_id, case=case)
        state.control.status = "completed"
        return state

    monkeypatch.setattr(cli, "run_case", fake_run_case)

    result = CliRunner().invoke(
        cli.app,
        [
            "run",
            "--gate-run-id",
            "gate-1",
            "--dt",
            "2026-12-09",
            "--run-id",
            "run-1",
            "--pipeline-run-id",
            "pipeline-1",
            "--focus-finding-id",
            "IV-1-03",
            "--spark-application-id",
            "app-1",
            "--generator-manifest-path",
            str(tmp_path / "generator.json"),
            "--include-airflow-task-logs",
            "--stream-window-json",
            str(stream_windows),
        ],
    )

    assert result.exit_code == 0, result.output
    assert result.output.startswith(cli.CRT_AGENT_BANNER)
    case = captured["case"]
    assert isinstance(case, AgentCase)
    assert case.gate_run_id == "gate-1"
    assert case.target_dt == date(2026, 12, 9)
    assert case.pipeline_run_id == "pipeline-1"
    assert case.focus_finding_ids == ("IV-1-03",)
    assert case.spark_application_ids == ("app-1",)
    assert case.generator_manifest_path == str((tmp_path / "generator.json").resolve())
    assert case.include_airflow_task_logs
    assert case.stream_windows[0].name == "heat-1h"
    assert '"run_id": "run-1"' in result.output


def test_resume_command_invokes_service(monkeypatch: Any) -> None:
    captured: dict[str, object] = {}

    async def fake_resume(
        settings: object,
        *,
        run_id: str,
        probe_decision: str | None = None,
        reason: str = "",
    ) -> CrtAgentState:
        captured.update(settings=settings, run_id=run_id)
        state = CrtAgentState.initial(run_id=run_id)
        state.control.status = "completed"
        return state

    monkeypatch.setattr(cli, "resume_run", fake_resume)

    result = CliRunner().invoke(cli.app, ["resume", "run-1"])

    assert result.exit_code == 0, result.output
    assert result.output.startswith(cli.CRT_AGENT_BANNER)
    assert captured["run_id"] == "run-1"
    assert '"status": "completed"' in result.output


def test_management_command_does_not_print_agent_banner() -> None:
    result = CliRunner().invoke(cli.app, ["version"])

    assert result.exit_code == 0, result.output
    assert cli.CRT_AGENT_BANNER not in result.output


def test_cancel_command_handles_missing_checkpoint(monkeypatch: Any) -> None:
    async def fake_cancel(
        settings: object,
        *,
        run_id: str,
        reason: str,
    ) -> CrtAgentState | None:
        return None

    monkeypatch.setattr(cli, "cancel_run", fake_cancel)

    result = CliRunner().invoke(cli.app, ["cancel", "run-1", "--reason", "test stop"])

    assert result.exit_code == 0, result.output
    assert "cancelled (no checkpoint found)" in result.output


def test_pause_command_invokes_service(monkeypatch: Any) -> None:
    async def fake_pause(settings: object, *, run_id: str, reason: str) -> CrtAgentState:
        state = CrtAgentState.initial(run_id=run_id)
        state.control.status = "paused"
        state.control.pause_requested = True
        return state

    monkeypatch.setattr(cli, "pause_run", fake_pause)

    result = CliRunner().invoke(cli.app, ["pause", "run-1", "--reason", "test pause"])

    assert result.exit_code == 0, result.output
    assert '"status": "paused"' in result.output


def test_cube_meta_command_prints_allowed_cube_names(monkeypatch: Any) -> None:
    async def fake_meta() -> dict[str, object]:
        return {
            "cubes": [
                {"name": "consume_pairing_orphans"},
                {"name": "verify_heat"},
            ]
        }

    monkeypatch.setattr(cli, "_load_cube_meta", fake_meta)

    result = CliRunner().invoke(cli.app, ["cube-meta"])

    assert result.exit_code == 0, result.output
    assert "consume_pairing_orphans" in result.output
    assert '"cube_count": 2' in result.output


def test_cube_query_command_accepts_json_not_sql(monkeypatch: Any, tmp_path: Any) -> None:
    query_path = tmp_path / "query.json"
    query_path.write_text(
        '{"dimensions":["consume_pairing_orphans.leave_event_id"],"limit":5}',
        encoding="utf-8",
    )

    async def fake_query(query: CubeQuery) -> CubeQueryResult:
        assert query.limit == 5
        return CubeQueryResult(
            rows=[{"consume_pairing_orphans.leave_event_id": "leave-1"}],
            query=query,
        )

    monkeypatch.setattr(cli, "_load_cube_query", fake_query)

    result = CliRunner().invoke(cli.app, ["cube-query", str(query_path)])

    assert result.exit_code == 0, result.output
    assert '"row_count": 1' in result.output
    assert "leave-1" in result.output
