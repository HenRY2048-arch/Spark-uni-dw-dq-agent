"""从 Airflow REST API 读取 DAG、task 和日志。"""

from __future__ import annotations

import base64
from typing import Any
from urllib.parse import quote

from crt_agent.providers.http import BoundedHttpClient


class AirflowClient:
    """封装 Agent 会用到的 Airflow 只读接口。"""

    def __init__(
        self,
        base_url: str,
        *,
        username: str | None = None,
        password: str | None = None,
        timeout_seconds: float = 20.0,
        max_response_bytes: int = 25 * 1024 * 1024,
        http_client: BoundedHttpClient | None = None,
    ) -> None:
        headers: dict[str, str] = {"Accept": "application/json"}
        if username is not None and password is not None:
            token = base64.b64encode(f"{username}:{password}".encode()).decode()
            headers["Authorization"] = f"Basic {token}"
        self._http = http_client or BoundedHttpClient(
            f"{base_url.rstrip('/')}/api/v1",
            headers=headers,
            timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes,
        )

    async def __aenter__(self) -> AirflowClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.close()

    async def get_dag_run(self, dag_id: str, run_id: str) -> dict[str, Any]:
        payload = await self._http.get_json(f"dags/{_seg(dag_id)}/dagRuns/{_seg(run_id)}")
        return _require_dict(payload)

    async def list_task_instances(
        self,
        dag_id: str,
        run_id: str,
        *,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        payload = await self._http.get_json(
            f"dags/{_seg(dag_id)}/dagRuns/{_seg(run_id)}/taskInstances",
            params={"limit": limit},
        )
        return _task_instances(payload)

    async def get_task_instance(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
    ) -> dict[str, Any]:
        payload = await self._http.get_json(
            f"dags/{_seg(dag_id)}/dagRuns/{_seg(run_id)}/taskInstances/{_seg(task_id)}"
        )
        return _require_dict(payload)

    async def get_task_log(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        try_number: int,
    ) -> str:
        return await self._http.get_text(
            f"dags/{_seg(dag_id)}/dagRuns/{_seg(run_id)}"
            f"/taskInstances/{_seg(task_id)}/logs/{try_number}"
        )


def _seg(value: str) -> str:
    return quote(value, safe="")


def _require_dict(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("Airflow response root must be an object")
    return value


def _task_instances(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, list):
        items = value
    elif isinstance(value, dict) and isinstance(value.get("task_instances"), list):
        items = value["task_instances"]
    else:
        raise ValueError("Airflow response does not contain task_instances")
    if not all(isinstance(item, dict) for item in items):
        raise ValueError("Airflow task instance entries must be objects")
    return items
