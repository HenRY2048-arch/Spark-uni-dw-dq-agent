from __future__ import annotations

from crt_agent.config.settings import AppSettings
from crt_agent.persistence.database import build_database
from crt_agent.persistence.object_store import ObjectStore


def test_sqlite_database_ping():
    settings = AppSettings(
        _env_file=None,
        database_url="sqlite+pysqlite:///:memory:",
    )
    database = build_database(settings)
    database.ping()
    database.dispose()


async def test_object_store_uses_path_style_prefix():
    calls: list[dict] = []

    class Client:
        def put_object(self, **kwargs):
            calls.append(kwargs)

        def get_object(self, **kwargs):
            class Body:
                def read(self):
                    return b"hello"

            return {"Body": Body()}

    store = ObjectStore(
        bucket="crt-lake",
        endpoint_url="http://localhost:8333",
        access_key="",
        secret_key="",
        prefix="agent",
        client=Client(),
    )
    assert await store.get_text("runs/run-1/report.md") == "hello"
    await store.put_text("runs/run-1/report.md", "hello")
    assert calls[0]["Key"] == "agent/runs/run-1/report.md"
