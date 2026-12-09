"""调用 OpenAI 或兼容 OpenAI 接口的模型服务。"""

from __future__ import annotations

import os

from .base import LLMAdapter


class OpenAIAdapter(LLMAdapter):
    """通过 OpenAI SDK 发送聊天请求。"""

    def __init__(
        self,
        model: str = "gpt-4o-mini",
        api_key: str | None = None,
        base_url: str | None = None,
    ) -> None:
        try:
            from openai import AsyncOpenAI  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "OpenAI support requires the 'llm' extra: pip install 'crt-agent[llm]'"
            ) from exc

        self._model = model
        kwargs: dict[str, object] = {
            "api_key": api_key or os.environ.get("OPENAI_API_KEY"),
        }
        if base_url:
            kwargs["base_url"] = base_url
        self._client = AsyncOpenAI(**kwargs)

    @property
    def model(self) -> str:
        return self._model

    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
    ) -> tuple[str, int, int]:
        response = await self._client.chat.completions.create(
            model=self._model,
            max_tokens=max_tokens,
            messages=[
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
        )
        text = response.choices[0].message.content or ""
        usage = response.usage
        return (
            text,
            usage.prompt_tokens if usage else 0,
            usage.completion_tokens if usage else 0,
        )
