"""SeaweedFS/S3 对象存储适配器。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from typing import Any, cast

from crt_agent.config import AppSettings


class ObjectStore:
    """用异步方法读写 SeaweedFS/S3 文件。

    这里的 S3 使用 path-style，请求地址形如
    ``http://host/bucket/key``。
    """

    def __init__(
        self,
        *,
        bucket: str,
        endpoint_url: str,
        access_key: str,
        secret_key: str,
        region: str = "us-east-1",
        prefix: str = "",
        client: Any | None = None,
    ) -> None:
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        if client is not None:
            self._client = client
            return

        import boto3  # type: ignore[import-untyped]
        from botocore.config import Config  # type: ignore[import-untyped]

        self._client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
            ),
        )

    async def put_bytes(
        self,
        key: str,
        body: bytes,
        *,
        content_type: str = "application/octet-stream",
        metadata: Mapping[str, str] | None = None,
    ) -> str:
        object_key = self._key(key)

        def _put() -> None:
            self._client.put_object(
                Bucket=self.bucket,
                Key=object_key,
                Body=body,
                ContentType=content_type,
                Metadata=dict(metadata or {}),
            )

        await asyncio.to_thread(_put)
        return object_key

    async def put_text(
        self,
        key: str,
        body: str,
        *,
        content_type: str = "text/plain; charset=utf-8",
        metadata: Mapping[str, str] | None = None,
    ) -> str:
        return await self.put_bytes(
            key,
            body.encode("utf-8"),
            content_type=content_type,
            metadata=metadata,
        )

    async def put_json(
        self,
        key: str,
        payload: Any,
        *,
        metadata: Mapping[str, str] | None = None,
    ) -> str:
        body = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
        return await self.put_text(
            key,
            body + "\n",
            content_type="application/json; charset=utf-8",
            metadata=metadata,
        )

    async def get_bytes(self, key: str) -> bytes:
        object_key = self._key(key)

        def _get() -> bytes:
            response = self._client.get_object(
                Bucket=self.bucket,
                Key=object_key,
            )
            return cast(bytes, response["Body"].read())

        return await asyncio.to_thread(_get)

    async def get_text(self, key: str) -> str:
        return (await self.get_bytes(key)).decode("utf-8")

    async def get_json(self, key: str) -> Any:
        return json.loads(await self.get_text(key))

    async def exists(self, key: str) -> bool:
        object_key = self._key(key)

        def _exists() -> bool:
            try:
                self._client.head_object(Bucket=self.bucket, Key=object_key)
                return True
            except Exception as exc:
                response = getattr(exc, "response", {})
                code = response.get("Error", {}).get("Code")
                if code in {"404", "NoSuchKey", "NotFound"}:
                    return False
                raise

        return await asyncio.to_thread(_exists)

    def _key(self, key: str) -> str:
        clean = key.lstrip("/")
        return f"{self.prefix}/{clean}" if self.prefix else clean


def build_object_store(
    settings: AppSettings,
    *,
    prefix_override: str | None = None,
) -> ObjectStore:
    return ObjectStore(
        bucket=settings.object_store_bucket,
        endpoint_url=settings.object_store_endpoint,
        access_key=settings.object_store_access_key.get_secret_value(),
        secret_key=settings.object_store_secret_key.get_secret_value(),
        region=settings.object_store_region,
        prefix=(
            settings.object_store_prefix if prefix_override is None else prefix_override.strip("/")
        ),
    )
