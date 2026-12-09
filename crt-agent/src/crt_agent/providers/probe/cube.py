"""Cube REST API 薄适配器。

该适配器只负责 JWT、元数据读取和有界 Cube Query 执行，不解释业务语义，
也不接受或生成物理 SQL。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from typing import Any

from crt_agent.persistence.object_store import ObjectStore
from crt_agent.providers.http import BoundedHttpClient, UpstreamHttpError

from .cube_models import CubeQuery, CubeQueryResult


class CubeProbeError(RuntimeError):
    """Cube Probe 请求失败或结果不符合边界。"""


class CubeClient:
    def __init__(
        self,
        base_url: str,
        *,
        api_secret: str,
        group: str = "crt_agent_probe",
        timeout_seconds: float = 20.0,
        max_response_bytes: int = 25 * 1024 * 1024,
        max_rows: int = 1_000,
        token_ttl_seconds: int = 300,
        http_client: BoundedHttpClient | None = None,
    ) -> None:
        if not api_secret:
            raise ValueError("Cube api_secret 不能为空")
        if token_ttl_seconds <= 0:
            raise ValueError("Cube token_ttl_seconds 必须大于 0")
        self._api_secret = api_secret
        self._group = group
        self._token_ttl_seconds = token_ttl_seconds
        self._max_rows = max_rows
        self._http = http_client or BoundedHttpClient(
            base_url.rstrip("/"),
            timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes,
        )

    async def close(self) -> None:
        await self._http.close()

    async def meta(self) -> dict[str, Any]:
        try:
            payload = await self._http.get_json(
                "/cubejs-api/v1/meta",
                params={"extended": "true"},
                headers={"Authorization": self._token()},
            )
        except UpstreamHttpError as exc:
            raise CubeProbeError(str(exc)) from exc
        if not isinstance(payload, dict):
            raise CubeProbeError("Cube meta 返回根节点必须是对象")
        return payload

    async def load(
        self,
        query: CubeQuery,
        *,
        object_store: ObjectStore | None = None,
        raw_ref: str | None = None,
    ) -> CubeQueryResult:
        bounded = query.model_copy(update={"limit": min(query.limit, self._max_rows)})
        try:
            payload = await self._http.post_json(
                "/cubejs-api/v1/load",
                content=json.dumps(
                    {"query": bounded.model_dump(mode="json", exclude_none=True)},
                    ensure_ascii=False,
                ),
                headers={
                    "Authorization": self._token(),
                    "Content-Type": "application/json",
                },
            )
        except UpstreamHttpError as exc:
            raise CubeProbeError(str(exc)) from exc

        if not isinstance(payload, dict):
            raise CubeProbeError("Cube load 返回根节点必须是对象")
        if isinstance(payload.get("error"), str):
            raise CubeProbeError(payload["error"])
        rows = payload.get("data")
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise CubeProbeError("Cube load 缺少合法 data 行数组")
        if len(rows) > self._max_rows:
            raise CubeProbeError(f"Cube 返回行数超过上限 {self._max_rows}")
        annotation = payload.get("annotation")
        result = CubeQueryResult(
            rows=rows,
            annotation=annotation if isinstance(annotation, dict) else {},
            query=bounded,
            raw_ref=raw_ref,
        )
        if object_store is not None and raw_ref is not None:
            stored = await object_store.put_json(raw_ref, payload)
            result = result.model_copy(update={"raw_ref": stored})
        return result

    def _token(self) -> str:
        now = int(time.time())
        return _encode_hs256(
            {
                "iat": now,
                "exp": now + self._token_ttl_seconds,
                "sub": "crt-agent",
                "groups": [self._group],
            },
            self._api_secret,
        )


def _encode_hs256(payload: dict[str, Any], secret: str) -> str:
    header = {"alg": "HS256", "typ": "JWT"}
    encoded_header = _base64url(json.dumps(header, separators=(",", ":")).encode())
    encoded_payload = _base64url(json.dumps(payload, separators=(",", ":")).encode())
    signing_input = f"{encoded_header}.{encoded_payload}".encode()
    signature = hmac.new(secret.encode(), signing_input, hashlib.sha256).digest()
    return f"{encoded_header}.{encoded_payload}.{_base64url(signature)}"


def _base64url(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode()
