"""根据配置构造 Trino 客户端。"""

from __future__ import annotations

from crt_agent.config import AppSettings

from .trino import TrinoClient


def build_trino_client(settings: AppSettings) -> TrinoClient:
    return TrinoClient(
        settings.trino_base_url,
        user=settings.trino_user,
        catalog=settings.trino_catalog,
        schema=settings.trino_schema,
        timeout_seconds=settings.http_timeout_seconds,
        max_response_bytes=settings.http_max_response_bytes,
    )
