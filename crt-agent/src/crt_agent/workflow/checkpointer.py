"""LangGraph PostgreSQL checkpoint 工厂。"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager

from crt_agent.config import AppSettings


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
) -> Iterator[object]:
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
) -> AsyncIterator[object]:
    """创建异步 LangGraph PostgreSQL checkpointer。"""
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

    async with AsyncPostgresSaver.from_conn_string(_psycopg_dsn(settings)) as saver:
        if setup:
            await saver.setup()
        yield saver
