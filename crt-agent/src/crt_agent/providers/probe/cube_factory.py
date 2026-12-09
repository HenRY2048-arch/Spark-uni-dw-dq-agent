"""按配置创建 Cube 薄适配器。"""

from __future__ import annotations

from crt_agent.config import AppSettings

from .cube import CubeClient


def build_cube_client(settings: AppSettings) -> CubeClient | None:
    if settings.cube_base_url is None or settings.cube_api_secret is None:
        return None
    return CubeClient(
        settings.cube_base_url,
        api_secret=settings.cube_api_secret.get_secret_value(),
        group=settings.cube_probe_group,
        timeout_seconds=settings.http_timeout_seconds,
        max_response_bytes=settings.http_max_response_bytes,
        max_rows=settings.cube_probe_max_rows,
    )
