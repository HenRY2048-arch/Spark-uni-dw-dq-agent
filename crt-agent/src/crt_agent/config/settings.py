"""CRT Agent 服务运行配置。"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseSettings):
    """基于环境变量的服务配置。

    所有变量使用 ``CRT_AGENT_`` 前缀。敏感值使用 :class:`SecretStr`，
    且不会出现在 ``safe_summary()`` 中。
    """

    model_config = SettingsConfigDict(
        env_prefix="CRT_AGENT_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    environment: str = "local"
    database_url: SecretStr = SecretStr(
        "postgresql+psycopg://crt_agent:crt_agent@localhost:5432/crt_agent"
    )
    database_echo: bool = False

    object_store_endpoint: str = "http://localhost:8333"
    object_store_access_key: SecretStr = SecretStr("")
    object_store_secret_key: SecretStr = SecretStr("")
    object_store_bucket: str = "crt-lake"
    object_store_prefix: str = "agent"
    object_store_region: str = "us-east-1"

    http_timeout_seconds: float = 20.0
    http_max_response_bytes: int = 25 * 1024 * 1024

    airflow_base_url: str | None = None
    airflow_username: str | None = None
    airflow_password: SecretStr | None = None
    spark_history_url: str | None = None
    spark_history_authorization: SecretStr | None = None
    trino_base_url: str = "http://localhost:8081"
    trino_user: str = "crt"
    trino_catalog: str = "delta_lake"
    trino_schema: str = "default"

    llm_provider: str = "none"
    llm_model: str | None = None
    llm_base_url: str | None = None
    llm_max_attempts: int = 3
    openai_api_key: SecretStr | None = None
    anthropic_api_key: SecretStr | None = None
    deepseek_api_key: SecretStr | None = None
    deepseek_base_url: str = "https://api.deepseek.com"
    ollama_base_url: str = "http://localhost:11434"

    report_output_dir: Path = Path("local/reports")
    skills_dir: Path = Path("skills")
    log_level: str = "INFO"

    def safe_summary(self) -> dict[str, object]:
        """返回不包含敏感值的日志安全配置摘要。"""
        return {
            "environment": self.environment,
            "database": _redact_url(self.database_url.get_secret_value()),
            "object_store_endpoint": self.object_store_endpoint,
            "object_store_bucket": self.object_store_bucket,
            "object_store_prefix": self.object_store_prefix,
            "http_timeout_seconds": self.http_timeout_seconds,
            "http_max_response_bytes": self.http_max_response_bytes,
            "airflow_base_url": self.airflow_base_url,
            "spark_history_url": self.spark_history_url,
            "trino_base_url": self.trino_base_url,
            "llm_provider": self.llm_provider,
            "llm_model": self.llm_model,
            "report_output_dir": str(self.report_output_dir),
            "skills_dir": str(self.skills_dir),
        }


def _redact_url(url: str) -> str:
    if "://" not in url:
        return url
    scheme, rest = url.split("://", 1)
    if "@" not in rest:
        return url
    host = rest.rsplit("@", 1)[1]
    return f"{scheme}://***@{host}"


@lru_cache(maxsize=1)
def get_settings() -> AppSettings:
    """每个进程只加载一次配置。"""
    return AppSettings()
