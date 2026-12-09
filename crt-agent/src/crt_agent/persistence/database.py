"""共享 PostgreSQL 实例的 SQLAlchemy session 管理。"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from crt_agent.config import AppSettings


class Base(DeclarativeBase):
    """所有 CRT Agent 数据库表的基类。"""


class Database:
    """管理数据库连接和读写会话。

    这是同步 SQLAlchemy；异步 pipeline 需要调用时，可以放到
    ``asyncio.to_thread`` 中执行。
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
