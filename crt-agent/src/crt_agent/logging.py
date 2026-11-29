"""最小化进程日志配置。"""

from __future__ import annotations

import logging


def configure_logging(level: str = "INFO") -> None:
    """在服务入口统一配置 stderr 日志。"""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
