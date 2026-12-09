"""发送只读 HTTP 请求，并限制超时和响应大小。"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

import httpx


class UpstreamHttpError(RuntimeError):
    """上游 HTTP 请求失败；异常文本不会带认证信息。"""

    def __init__(
        self,
        method: str,
        url: str,
        status_code: int | None,
        message: str,
    ) -> None:
        self.method = method
        self.url = url
        self.status_code = status_code
        self.message = message
        super().__init__(
            f"{method} {url} failed"
            + (f" with HTTP {status_code}" if status_code is not None else "")
            + f": {message}"
        )


class BoundedHttpClient:
    """发送 GET、POST、DELETE 请求，并阻止过大的响应。"""

    def __init__(
        self,
        base_url: str,
        *,
        headers: Mapping[str, str] | None = None,
        timeout_seconds: float = 20.0,
        max_response_bytes: int = 25 * 1024 * 1024,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be positive")
        self.base_url = base_url.rstrip("/")
        self.max_response_bytes = max_response_bytes
        self._client = client or httpx.AsyncClient(
            timeout=timeout_seconds,
            headers=dict(headers or {}),
            follow_redirects=False,
        )
        self._owns_client = client is None

    async def __aenter__(self) -> BoundedHttpClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def get_json(
        self,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Any:
        body = await self._request("GET", path, params=params, headers=headers)
        try:
            return json.loads(body)
        except json.JSONDecodeError as exc:
            raise UpstreamHttpError("GET", path, None, "response is not valid JSON") from exc

    async def get_text(
        self,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> str:
        body = await self._request("GET", path, params=params, headers=headers)
        return body.decode("utf-8", errors="replace")

    async def post_json(
        self,
        path: str,
        *,
        content: str | bytes | None = None,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Any:
        body = await self._request(
            "POST",
            path,
            params=params,
            content=content,
            headers=headers,
        )
        try:
            return json.loads(body)
        except json.JSONDecodeError as exc:
            raise UpstreamHttpError("POST", path, None, "response is not valid JSON") from exc

    async def delete(self, path: str) -> None:
        """发送 DELETE 请求，通常用来取消 Trino 的延迟查询。"""
        await self._request("DELETE", path, params=None)

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None,
        content: str | bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> bytes:
        url = path if path.startswith(("http://", "https://")) else _join_url(self.base_url, path)
        try:
            request = self._client.build_request(
                method,
                url,
                params=params,
                content=content,
                headers=headers,
            )
            response = await self._client.send(request, stream=True)
        except httpx.HTTPError as exc:
            raise UpstreamHttpError(method, url, None, str(exc)) from exc

        try:
            content_length = response.headers.get("Content-Length")
            if content_length is not None:
                try:
                    if int(content_length) > self.max_response_bytes:
                        raise UpstreamHttpError(
                            method,
                            url,
                            response.status_code,
                            f"response exceeds {self.max_response_bytes} bytes",
                        )
                except ValueError:
                    pass

            chunks: list[bytes] = []
            size = 0
            async for chunk in response.aiter_bytes():
                size += len(chunk)
                if size > self.max_response_bytes:
                    raise UpstreamHttpError(
                        method,
                        url,
                        response.status_code,
                        f"response exceeds {self.max_response_bytes} bytes",
                    )
                chunks.append(chunk)
            body = b"".join(chunks)
        finally:
            await response.aclose()

        if response.status_code >= 400:
            preview = body[:512].decode("utf-8", errors="replace")
            raise UpstreamHttpError(
                method,
                url,
                response.status_code,
                preview,
            )
        return body


def _join_url(base_url: str, path: str) -> str:
    return f"{base_url.rstrip('/')}/{path.lstrip('/')}"
