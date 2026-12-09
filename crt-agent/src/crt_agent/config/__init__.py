"""读取环境变量，并提供统一配置对象。"""

from .settings import AppSettings, get_settings

__all__ = ["AppSettings", "get_settings"]
