"""调用 AWS Bedrock 模型。"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor

from .base import LLMAdapter, LLMOutputTruncatedError


class BedrockAdapter(LLMAdapter):
    """通过 Bedrock Converse API 发送聊天请求。"""

    DEFAULT_MODEL = "amazon.nova-pro-v1:0"

    def __init__(
        self,
        model: str | None = None,
        profile: str | None = None,
        region: str = "us-east-1",
        max_workers: int = 8,
    ) -> None:
        try:
            import boto3  # type: ignore[import-untyped]
        except ImportError as exc:
            raise RuntimeError("Bedrock support requires boto3") from exc

        self._model = model or self.DEFAULT_MODEL
        session = boto3.Session(profile_name=profile, region_name=region)
        self._client = session.client("bedrock-runtime", region_name=region)
        self._executor = ThreadPoolExecutor(max_workers=max_workers)

    @property
    def model(self) -> str:
        return self._model

    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
        *,
        json_mode: bool = False,
    ) -> tuple[str, int, int]:
        _ = json_mode
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._executor,
            self._invoke,
            system,
            user,
            max_tokens,
        )

    def _invoke(self, system: str, user: str, max_tokens: int) -> tuple[str, int, int]:
        response = self._client.converse(
            modelId=self._model,
            system=[{"text": system}],
            messages=[{"role": "user", "content": [{"text": user}]}],
            inferenceConfig={"maxTokens": max_tokens},
        )
        if response.get("stopReason") == "max_tokens":
            raise LLMOutputTruncatedError("model output reached maxTokens")
        text = response["output"]["message"]["content"][0]["text"]
        usage = response.get("usage", {})
        return text, int(usage.get("inputTokens", 0)), int(usage.get("outputTokens", 0))
