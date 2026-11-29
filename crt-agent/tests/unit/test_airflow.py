from __future__ import annotations

import httpx

from crt_agent.providers.http import BoundedHttpClient
from crt_agent.providers.runtime.airflow import AirflowClient


async def test_task_instances_are_normalized():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/dags/crt daily/dagRuns/run:1/taskInstances"
        assert request.url.raw_path.startswith(
            b"/api/v1/dags/crt%20daily/dagRuns/run%3A1/taskInstances"
        )
        assert request.url.params["limit"] == "10"
        return httpx.Response(
            200,
            json={"task_instances": [{"task_id": "dim", "state": "success"}]},
            request=request,
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as raw:
        http = BoundedHttpClient("https://airflow.test/api/v1", client=raw)
        client = AirflowClient("https://airflow.test", http_client=http)
        tasks = await client.list_task_instances("crt daily", "run:1", limit=10)
        assert tasks == [{"task_id": "dim", "state": "success"}]
