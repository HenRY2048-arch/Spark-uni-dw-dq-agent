from __future__ import annotations

import httpx
import pytest

from crt_agent.providers.http import BoundedHttpClient, UpstreamHttpError


async def test_json_response_is_bounded_and_parsed():
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={"ok": True}, request=request)
    )
    async with httpx.AsyncClient(transport=transport) as raw:
        client = BoundedHttpClient(
            "https://example.test/api",
            client=raw,
            max_response_bytes=1024,
        )
        assert await client.get_json("health") == {"ok": True}


async def test_oversized_response_is_rejected():
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, content=b"x" * 20, request=request)
    )
    async with httpx.AsyncClient(transport=transport) as raw:
        client = BoundedHttpClient(
            "https://example.test",
            client=raw,
            max_response_bytes=10,
        )
        with pytest.raises(UpstreamHttpError, match="exceeds 10 bytes"):
            await client.get_text("large")


async def test_http_error_includes_response_preview():
    transport = httpx.MockTransport(
        lambda request: httpx.Response(404, text="not found", request=request)
    )
    async with httpx.AsyncClient(transport=transport) as raw:
        client = BoundedHttpClient("https://example.test", client=raw)
        with pytest.raises(UpstreamHttpError) as raised:
            await client.get_json("missing")
        assert raised.value.status_code == 404
        assert "not found" in str(raised.value)
