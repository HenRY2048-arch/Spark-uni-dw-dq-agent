"""共享 PostgreSQL 实例的 SQLAlchemy session 管理。"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from crt_agent.config import AppSettings


class Base(DeclarativeBase):
    """CRT Agent 表的 SQLAlchemy 声明式基类。"""


class Database:
    """同步 SQLAlchemy engine 和 session 工厂。

    如果 pipeline 节点需要在不阻塞事件循环的情况下保存状态，可以通过
    ``asyncio.to_thread`` 调用这些方法。
    """

    def __init__(self, url: str, *, echo: bool = False) -> None:
        self.engine: Engine = create_engine(
            url,
            echo=echo,
            pool_pre_ping=True,
        )
        self._session_factory = sessionmaker(
            bind=self.engine,
            expire_on_commit=False,
            class_=Session,
        )

    @contextmanager
    def session(self) -> Iterator[Session]:
        session = self._session_factory()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def ping(self) -> None:
        with self.engine.connect() as connection:
            connection.execute(text("SELECT 1"))

    def dispose(self) -> None:
        self.engine.dispose()


def build_database(settings: AppSettings) -> Database:
    return Database(
        settings.database_url.get_secret_value(),
        echo=settings.database_echo,
    )
