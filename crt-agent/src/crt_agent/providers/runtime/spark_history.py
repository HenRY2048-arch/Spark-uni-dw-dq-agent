"""有界 Spark History Server 证据采集。"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any
from urllib.parse import quote

from crt_agent.providers.http import BoundedHttpClient, UpstreamHttpError

_SENSITIVE = re.compile(
    r"(secret|password|token|credential|access[._-]?key|private[._-]?key|"
    r"keytab|cookie)",
    re.IGNORECASE,
)


class SparkHistoryClient:
    """读取有界的 application、stage、SQL 和 environment 快照。"""

    def __init__(
        self,
        base_url: str,
        *,
        authorization: str | None = None,
        timeout_seconds: float = 20.0,
        max_response_bytes: int = 25 * 1024 * 1024,
        http_client: BoundedHttpClient | None = None,
    ) -> None:
        base = base_url.rstrip("/")
        if not base.endswith("/api/v1"):
            base = f"{base}/api/v1"
        headers = {
            "Accept": "application/json",
            "User-Agent": "crt-agent/spark-history",
        }
        if authorization:
            headers["Authorization"] = authorization
        self._http = http_client or BoundedHttpClient(
            base,
            headers=headers,
            timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes,
        )

    async def __aenter__(self) -> SparkHistoryClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.close()

    async def applications(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        payload = await self._http.get_json(
            "applications",
            params={"status": status, "limit": limit},
        )
        return _as_dict_list(payload, "applications")

    async def get_application(self, app_id: str) -> dict[str, Any]:
        payload = await self._http.get_json(_app_path(app_id))
        return _as_dict(payload)

    async def jobs(
        self,
        app_id: str,
        *,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        payload = await self._http.get_json(
            _app_path(app_id, "jobs"),
            params={"status": status},
        )
        return _as_dict_list(payload, "jobs")

    async def stages(
        self,
        app_id: str,
        *,
        status: str | None = None,
        summaries: bool = False,
    ) -> list[dict[str, Any]]:
        payload = await self._http.get_json(
            _app_path(app_id, "stages"),
            params={
                "status": status,
                "withSummaries": str(summaries).lower() if summaries else None,
                "quantiles": "0.0,0.5,0.95,0.99,1.0" if summaries else None,
            },
        )
        return _as_dict_list(payload, "stages")

    async def environment(self, app_id: str, *, sanitize: bool = True) -> dict[str, Any]:
        payload = await self._http.get_json(_app_path(app_id, "environment"))
        result = _as_dict(payload)
        return sanitize_environment(result) if sanitize else result

    async def sql_executions(
        self,
        app_id: str,
        *,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        payload = await self._http.get_json(
            _app_path(app_id, "sql"),
            params={
                "details": "false",
                "planDescription": "false",
                "offset": 0,
                "length": limit,
            },
        )
        return _as_dict_list(payload, "sql executions")

    async def sql_execution(
        self,
        app_id: str,
        execution_id: str,
    ) -> dict[str, Any]:
        payload = await self._http.get_json(
            _app_path(app_id, f"sql/{quote(execution_id, safe='')}"),
            params={"details": "true", "planDescription": "true"},
        )
        return _as_dict(payload)

    async def collect_failure(
        self,
        app_id: str,
        *,
        stage_limit: int = 8,
        task_limit: int = 20,
    ) -> dict[str, Any]:
        failed_stages = await self.stages(app_id, status="failed")
        return {
            "profile": "failure",
            "application_id": app_id,
            "failed_jobs": await self.jobs(app_id, status="failed"),
            "failed_stages": await self._stage_evidence(
                app_id,
                earliest_stages(failed_stages, stage_limit),
                task_limit=task_limit,
                failed_only=True,
            ),
            "executors": await self._http.get_json(_app_path(app_id, "allexecutors")),
            "environment": await self.environment(app_id),
            "sql_executions": await self.sql_executions(app_id),
            "limitations": [
                "Driver logs and cluster-manager termination reasons are not "
                "part of this History Server snapshot."
            ],
        }

    async def collect_slow(
        self,
        app_id: str,
        *,
        stage_limit: int = 8,
        task_limit: int = 20,
    ) -> dict[str, Any]:
        stages = await self.stages(app_id, summaries=True)
        return {
            "profile": "slow",
            "application_id": app_id,
            "jobs": await self.jobs(app_id),
            "longest_stages": await self._stage_evidence(
                app_id,
                top_stages(stages, stage_limit),
                task_limit=task_limit,
                failed_only=False,
            ),
            "executors": await self._http.get_json(_app_path(app_id, "allexecutors")),
            "environment": await self.environment(app_id),
            "sql_executions": await self.sql_executions(app_id),
        }

    async def collect_sql(
        self,
        app_id: str,
        execution_id: str,
        *,
        stage_limit: int = 8,
        task_limit: int = 20,
    ) -> dict[str, Any]:
        stages = await self.stages(app_id, summaries=True)
        return {
            "profile": "sql",
            "application_id": app_id,
            "execution_id": execution_id,
            "sql_execution": await self.sql_execution(app_id, execution_id),
            "jobs": await self.jobs(app_id),
            "longest_stages": await self._stage_evidence(
                app_id,
                top_stages(stages, stage_limit),
                task_limit=task_limit,
                failed_only=False,
            ),
            "environment": await self.environment(app_id),
        }

    async def _stage_evidence(
        self,
        app_id: str,
        stages: list[dict[str, Any]],
        *,
        task_limit: int,
        failed_only: bool,
    ) -> list[dict[str, Any]]:
        evidence: list[dict[str, Any]] = []
        for stage in stages:
            stage_id = stage.get("stageId")
            if stage_id is None:
                continue
            attempt_id = int(stage.get("attemptId", 0))
            root = _app_path(app_id, f"stages/{stage_id}/{attempt_id}")
            item: dict[str, Any] = {"stage": stage}
            try:
                item["task_summary"] = await self._http.get_json(
                    f"{root}/taskSummary",
                    params={"quantiles": "0.0,0.5,0.95,0.99,1.0"},
                )
                item["tasks"] = await self._http.get_json(
                    f"{root}/taskList",
                    params={
                        "offset": 0,
                        "length": task_limit,
                        "sortBy": None if failed_only else "-runtime",
                        "status": "failed" if failed_only else None,
                    },
                )
            except UpstreamHttpError as exc:
                item["collection_error"] = str(exc)
            evidence.append(item)
        return evidence


def _app_path(app_id: str, suffix: str = "") -> str:
    root = f"applications/{quote(app_id, safe='/')}"
    return f"{root}/{suffix.lstrip('/')}" if suffix else root


def _as_dict(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("Spark History response root must be an object")
    return value


def _as_dict_list(value: Any, label: str) -> list[dict[str, Any]]:
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ValueError(f"Spark History {label} response must be a list of objects")
    return value


def sanitize_environment(payload: dict[str, Any]) -> dict[str, Any]:
    """保留有用的运行属性，同时脱敏敏感值。"""
    result: dict[str, Any] = {}
    runtime = payload.get("runtime")
    if isinstance(runtime, dict):
        result["runtime"] = runtime

    properties: list[list[Any]] = []
    for entry in payload.get("sparkProperties", []):
        if not isinstance(entry, list) or len(entry) < 2:
            continue
        key, value = str(entry[0]), entry[1]
        properties.append([key, "<redacted>" if _SENSITIVE.search(key) else value])
    result["spark_properties"] = properties

    allowed = {"java.version", "java.vendor", "os.name", "os.version", "os.arch"}
    result["system_properties"] = {
        str(entry[0]): entry[1]
        for entry in payload.get("systemProperties", [])
        if isinstance(entry, list) and len(entry) >= 2 and entry[0] in allowed
    }
    return result


def stage_duration_ms(stage: dict[str, Any]) -> float:
    def parse(value: Any) -> datetime | None:
        if not isinstance(value, str):
            return None
        try:
            return datetime.fromisoformat(value.replace("GMT", "+00:00").replace("Z", "+00:00"))
        except ValueError:
            return None

    start = parse(stage.get("submissionTime"))
    end = parse(stage.get("completionTime"))
    if start is not None and end is not None:
        return max(0.0, (end - start).total_seconds() * 1000)
    return float(stage.get("executorRunTime") or 0)


def top_stages(stages: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    return sorted(stages, key=stage_duration_ms, reverse=True)[:limit]


def earliest_stages(stages: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    return sorted(
        stages,
        key=lambda stage: str(stage.get("submissionTime") or ""),
    )[:limit]
