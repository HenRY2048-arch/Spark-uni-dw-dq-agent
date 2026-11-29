from __future__ import annotations

import httpx

from crt_agent.providers.http import BoundedHttpClient
from crt_agent.providers.runtime.spark_history import (
    SparkHistoryClient,
    sanitize_environment,
    top_stages,
)


def test_environment_is_sanitized():
    payload = {
        "runtime": {"javaVersion": "11"},
        "sparkProperties": [
            ["spark.master", "local[2]"],
            ["spark.hadoop.fs.s3a.secret.key", "do-not-return"],
        ],
        "systemProperties": [
            ["java.version", "11"],
            ["user.home", "/home/secret"],
        ],
    }
    result = sanitize_environment(payload)
    assert result["spark_properties"][0] == ["spark.master", "local[2]"]
    assert result["spark_properties"][1][1] == "<redacted>"
    assert result["system_properties"] == {"java.version": "11"}


def test_top_stages_uses_elapsed_time():
    stages = [
        {
            "stageId": 1,
            "submissionTime": "2026-01-01T00:00:00Z",
            "completionTime": "2026-01-01T00:00:01Z",
        },
        {
            "stageId": 2,
            "submissionTime": "2026-01-01T00:00:00Z",
            "completionTime": "2026-01-01T00:00:03Z",
        },
    ]
    assert [item["stageId"] for item in top_stages(stages, 1)] == [2]


async def test_client_reads_bounded_application_list():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/applications"
        return httpx.Response(200, json=[{"id": "app-1"}], request=request)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as raw:
        http = BoundedHttpClient("https://spark.test/api/v1", client=raw)
        client = SparkHistoryClient("https://spark.test", http_client=http)
        assert await client.applications(limit=1) == [{"id": "app-1"}]
