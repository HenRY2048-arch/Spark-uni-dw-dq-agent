"""创建把 LangGraph 运行状态保存到 PostgreSQL 的 checkpointer。"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any, cast

from langgraph.checkpoint.base import BaseCheckpointSaver
from langmigrate import OnUnknownRevision

from crt_agent.config import AppSettings

STATE_MIGRATIONS_DIR = Path(__file__).resolve().parents[3] / "workflow_state_migrations"


def _psycopg_dsn(settings: AppSettings) -> str:
    """把 SQLAlchemy URL 转为 psycopg 可接受的 DSN。"""
    return settings.database_url.get_secret_value().replace(
        "postgresql+psycopg://",
        "postgresql://",
        1,
    )


@contextmanager
def postgres_checkpointer(
    settings: AppSettings,
    *,
    setup: bool = False,
) -> Iterator[BaseCheckpointSaver[Any]]:
    """创建同步 LangGraph PostgreSQL checkpointer。"""
    from langgraph.checkpoint.postgres import PostgresSaver

    with PostgresSaver.from_conn_string(_psycopg_dsn(settings)) as saver:
        if setup:
            saver.setup()
        yield saver


@asynccontextmanager
async def async_postgres_checkpointer(
    settings: AppSettings,
    *,
    setup: bool = False,
) -> AsyncIterator[BaseCheckpointSaver[Any]]:
    """创建异步 LangGraph PostgreSQL checkpointer。"""
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

    async with AsyncPostgresSaver.from_conn_string(_psycopg_dsn(settings)) as saver:
        if setup:
            await saver.setup()
        yield saver


def with_state_migrations(
    saver: BaseCheckpointSaver[Any],
    *,
    migrations_dir: str | Path = STATE_MIGRATIONS_DIR,
    write_back: bool = True,
    on_unknown_revision: OnUnknownRevision = "raise",
) -> BaseCheckpointSaver[Any]:
    """Wrap a LangGraph saver with declarative CrtAgentState migrations."""

    from langmigrate import setup_langmigrate

    return cast(
        BaseCheckpointSaver[Any],
        setup_langmigrate(
            saver,
            Path(migrations_dir),
            write_back=write_back,
            on_unknown_revision=on_unknown_revision,
        ),
    )


@contextmanager
def postgres_checkpointer_with_migrations(
    settings: AppSettings,
    *,
    setup: bool = True,
    migrations_dir: str | Path = STATE_MIGRATIONS_DIR,
    write_back: bool = True,
    on_unknown_revision: OnUnknownRevision = "raise",
) -> Iterator[BaseCheckpointSaver[Any]]:
    """Create the configured checkpointer and apply lazy State migrations."""

    with postgres_checkpointer(settings, setup=setup) as base_saver:
        yield with_state_migrations(
            base_saver,
            migrations_dir=migrations_dir,
            write_back=write_back,
            on_unknown_revision=on_unknown_revision,
        )


@asynccontextmanager
async def async_postgres_checkpointer_with_migrations(
    settings: AppSettings,
    *,
    setup: bool = True,
    migrations_dir: str | Path = STATE_MIGRATIONS_DIR,
    write_back: bool = True,
    on_unknown_revision: OnUnknownRevision = "raise",
) -> AsyncIterator[BaseCheckpointSaver[Any]]:
    """Create the async checkpointer and apply lazy CrtAgentState migrations."""

    async with async_postgres_checkpointer(settings, setup=setup) as base_saver:
        yield with_state_migrations(
            base_saver,
            migrations_dir=migrations_dir,
            write_back=write_back,
            on_unknown_revision=on_unknown_revision,
        )
