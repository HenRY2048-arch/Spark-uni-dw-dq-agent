"""CRT Agent 命令行入口。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from crt_agent import __version__
from crt_agent.analysis import SkillRegistry
from crt_agent.config import get_settings
from crt_agent.logging import configure_logging
from crt_agent.providers.runtime.generator_manifest import GeneratorManifestReader

app = typer.Typer(
    name="crt-agent",
    help="Read-only diagnostic agent for the Community Real Time warehouse.",
    no_args_is_help=True,
)
console = Console()


@app.callback()
def main(
    log_level: Annotated[
        str | None,
        typer.Option("--log-level", help="Override the configured log level."),
    ] = None,
) -> None:
    """配置 CLI 进程。"""
    settings = get_settings()
    configure_logging(log_level or settings.log_level)


@app.command()
def version() -> None:
    """输出当前安装的 CRT Agent 版本。"""
    console.print(__version__)


@app.command("config")
def show_config() -> None:
    """输出不包含敏感值的运行配置。"""
    console.print_json(json.dumps(get_settings().safe_summary(), ensure_ascii=False))


@app.command("generator-manifest")
def show_generator_manifest(
    path: Annotated[Path, typer.Argument(help="Generator run manifest JSON path.")],
) -> None:
    """通过运行证据读取器读取 Generator manifest。"""
    import asyncio

    payload = asyncio.run(GeneratorManifestReader().read(path))
    console.print_json(json.dumps(payload, ensure_ascii=False))


@app.command("skills")
def list_skills(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Skill root; defaults to CRT_AGENT_SKILLS_DIR."),
    ] = None,
) -> None:
    """列出可发现的 Skill 文件。"""
    registry = SkillRegistry.discover(root or get_settings().skills_dir)
    table = Table("name", "status", "description")
    for skill in registry.list():
        table.add_row(skill.name, skill.status, skill.description)
    console.print(table)
