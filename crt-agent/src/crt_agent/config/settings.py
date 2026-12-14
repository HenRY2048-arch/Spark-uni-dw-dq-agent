"""CRT Agent 服务运行配置。"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseSettings):
    """从 CRT_AGENT_* 环境变量读取服务配置。

    数据库密码和 API Key 不会在配置摘要里显示。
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

    cube_base_url: str | None = None
    cube_api_secret: SecretStr | None = None
    cube_probe_group: str = "crt_agent_probe"
    cube_probe_max_rows: int = 1_000

    planned_lineage_path: Path = Path("../lineage/crt_plan_lineage.json")
    observed_lineage_dir: Path = Path("../lineage/observed")
    gate_semantic_directory: Path | None = None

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
    history_memory_path: Path = Path("local/history/history.sqlite3")
    log_level: str = "INFO"

    def safe_summary(self) -> dict[str, object]:
        """返回可以安全写入日志的配置摘要。"""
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
            "cube_base_url": self.cube_base_url,
            "cube_probe_group": self.cube_probe_group,
            "cube_probe_max_rows": self.cube_probe_max_rows,
            "planned_lineage_path": str(self.planned_lineage_path),
            "observed_lineage_dir": str(self.observed_lineage_dir),
            "gate_semantic_directory": (
                str(self.gate_semantic_directory)
                if self.gate_semantic_directory is not None
                else None
            ),
            "llm_provider": self.llm_provider,
            "llm_model": self.llm_model,
            "report_output_dir": str(self.report_output_dir),
            "skills_dir": str(self.skills_dir),
            "history_memory_path": str(self.history_memory_path),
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
    """读取一次配置，并在当前进程内重复使用。"""
    return AppSettings()
