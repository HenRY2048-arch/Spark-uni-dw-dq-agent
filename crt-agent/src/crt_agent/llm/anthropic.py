"""调用 Anthropic 模型。"""

from __future__ import annotations

import os

from .base import LLMAdapter, LLMOutputTruncatedError


class AnthropicAdapter(LLMAdapter):
    """通过 Anthropic SDK 发送聊天请求。"""

    def __init__(
        self,
        model: str = "claude-haiku-4-5-20251001",
        api_key: str | None = None,
    ) -> None:
        try:
            from anthropic import AsyncAnthropic
            from anthropic.types import TextBlock
        except ImportError as exc:
            raise RuntimeError(
                "Anthropic support requires the 'llm' extra: pip install 'crt-agent[llm]'"
            ) from exc

        self._model = model
        self._text_block_type = TextBlock
        self._client = AsyncAnthropic(api_key=api_key or os.environ.get("ANTHROPIC_API_KEY"))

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
        message = await self._client.messages.create(
            model=self._model,
            max_tokens=max_tokens,
            system=system,
            messages=[{"role": "user", "content": user}],
        )
        if message.stop_reason == "max_tokens":
            raise LLMOutputTruncatedError("model output reached max_tokens")
        text = "".join(
            block.text for block in message.content if isinstance(block, self._text_block_type)
        )
        return text, message.usage.input_tokens, message.usage.output_tokens
