from __future__ import annotations

import httpx

from crt_agent.providers.http import BoundedHttpClient
from crt_agent.providers.probe.trino import TrinoClient


async def test_columns_are_acquired_from_later_trino_poll_page():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "id": "query-1",
                    "nextUri": "https://trino.test/v1/statement/query-1/1",
                    "data": [],
                },
                request=request,
            )
        return httpx.Response(
            200,
            json={
                "id": "query-1",
                "columns": [{"name": "run_id", "type": "varchar"}],
                "data": [["gate-1"]],
            },
            request=request,
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as raw:
        http = BoundedHttpClient("https://trino.test", client=raw)
        client = TrinoClient("https://trino.test", http_client=http)
        result = await client.execute("SELECT run_id FROM run_manifest")

    assert result.as_dicts() == [{"run_id": "gate-1"}]
