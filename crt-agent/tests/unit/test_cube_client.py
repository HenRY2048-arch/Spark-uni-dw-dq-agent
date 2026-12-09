from __future__ import annotations

import json

import httpx
import pytest
from pydantic import ValidationError

from crt_agent.providers.http import BoundedHttpClient
from crt_agent.providers.probe import CubeClient, CubeFilter, CubeProbeError, CubeQuery


async def test_cube_client_uses_jwt_and_bounds_query_limit() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.path == "/cubejs-api/v1/load"
        assert request.headers["Authorization"]
        payload = json.loads(request.content)
        assert payload["query"]["limit"] == 25
        assert payload["query"]["filters"][0]["member"] == "consume_pairing.dt"
        return httpx.Response(
            200,
            json={
                "data": [{"consume_pairing.leave_event_id": "leave-1"}],
                "annotation": {"measures": {}, "dimensions": {}, "segments": {}},
            },
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = CubeClient(
        "http://cube.local",
        api_secret="secret",
        max_rows=25,
        http_client=BoundedHttpClient("http://cube.local", client=http_client),
    )

    result = await client.load(
        CubeQuery(
            dimensions=[
                "consume_pairing.leave_event_id",
                "consume_pairing.session_id",
            ],
            filters=[
                CubeFilter(
                    member="consume_pairing.dt",
                    operator="equals",
                    values=["2026-12-09"],
                )
            ],
            limit=100,
        )
    )

    assert len(requests) == 1
    assert result.rows[0]["consume_pairing.leave_event_id"] == "leave-1"
    assert result.query.limit == 25
    assert result.annotation


async def test_cube_client_loads_metadata_with_security_context() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/cubejs-api/v1/meta"
        assert request.url.params["extended"] == "true"
        assert request.headers["Authorization"].count(".") == 2
        return httpx.Response(200, json={"cubes": [{"name": "consume_pairing"}]})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = CubeClient(
        "http://cube.local",
        api_secret="secret",
        http_client=BoundedHttpClient("http://cube.local", client=http_client),
    )

    payload = await client.meta()

    assert payload["cubes"][0]["name"] == "consume_pairing"


def test_cube_query_rejects_raw_sql_and_empty_targets() -> None:
    with pytest.raises(ValidationError, match="Extra inputs"):
        CubeQuery.model_validate(
            {
                "dimensions": ["consume_pairing.item_id"],
                "sql": "SELECT * FROM delta_scan('/etc/passwd')",
            }
        )
    with pytest.raises(ValidationError, match="至少需要一个"):
        CubeQuery()


async def test_cube_client_surfaces_error_payload_with_http_200() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"error": "Delta scan failed"})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = CubeClient(
        "http://cube.local",
        api_secret="secret",
        http_client=BoundedHttpClient("http://cube.local", client=http_client),
    )

    with pytest.raises(CubeProbeError, match="Delta scan failed"):
        await client.load(CubeQuery(dimensions=["probe.item_id"]))
