"""调用 Anthropic 模型。"""

from __future__ import annotations

import os

from .base import LLMAdapter


class AnthropicAdapter(LLMAdapter):
    """通过 Anthropic SDK 发送聊天请求。"""

    def __init__(
        self,
        model: str = "claude-haiku-4-5-20251001",
        api_key: str | None = None,
    ) -> None:
        try:
            from anthropic import AsyncAnthropic  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "Anthropic support requires the 'llm' extra: pip install 'crt-agent[llm]'"
            ) from exc

        self._model = model
        self._client = AsyncAnthropic(api_key=api_key or os.environ.get("ANTHROPIC_API_KEY"))

    @property
    def model(self) -> str:
        return self._model

    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
    ) -> tuple[str, int, int]:
        message = await self._client.messages.create(
            model=self._model,
            max_tokens=max_tokens,
            system=system,
            messages=[{"role": "user", "content": user}],
        )
        text = message.content[0].text if message.content else ""
        return text, message.usage.input_tokens, message.usage.output_tokens
