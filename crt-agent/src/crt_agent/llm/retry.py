"""遇到临时性模型错误时，等待一段时间再重试。"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Sequence

from .base import LLMAdapter, ToolDefinition, ToolExecutor

logger = logging.getLogger(__name__)

_RETRIABLE_PATTERNS = (
    "rate_limit",
    "ratelimit",
    "rate limit",
    "overloaded",
    "429",
    "500",
    "502",
    "503",
    "504",
    "529",
    "timeout",
    "timed out",
    "connection",
    "temporarily",
    "too many requests",
    "capacity",
)


def is_retriable(exc: BaseException) -> bool:
    """根据错误文本判断是否值得重试。"""
    text = f"{type(exc).__name__} {exc}".lower()
    return any(pattern in text for pattern in _RETRIABLE_PATTERNS)


class RetryingLLMAdapter(LLMAdapter):
    """给模型调用增加最大尝试次数和退避等待。"""

    def __init__(
        self,
        inner: LLMAdapter,
        max_attempts: int = 3,
        base_delay_seconds: float = 1.0,
        max_delay_seconds: float = 30.0,
        random_source: random.Random | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self._inner = inner
        self._max_attempts = max_attempts
        self._base_delay_seconds = base_delay_seconds
        self._max_delay_seconds = max_delay_seconds
        self._random = random_source or random.Random()

    @property
    def model(self) -> str:
        return self._inner.model

    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
        *,
        json_mode: bool = False,
    ) -> tuple[str, int, int]:
        last_error: BaseException | None = None
        for attempt in range(1, self._max_attempts + 1):
            try:
                return await self._inner.complete(
                    system,
                    user,
                    max_tokens,
                    json_mode=json_mode,
                )
            except Exception as exc:
                if not is_retriable(exc):
                    raise
                last_error = exc
                if attempt == self._max_attempts:
                    break
                delay = min(
                    self._base_delay_seconds * (2 ** (attempt - 1)) + self._random.uniform(0, 0.5),
                    self._max_delay_seconds,
                )
                logger.warning(
                    "LLM call failed (attempt %d/%d), retrying in %.2fs: %s",
                    attempt,
                    self._max_attempts,
                    delay,
                    exc,
                )
                await asyncio.sleep(delay)
        assert last_error is not None
        raise last_error

    async def complete_with_tools(
        self,
        system: str,
        user: str,
        tools: Sequence[ToolDefinition],
        execute_tool: ToolExecutor,
        max_tokens: int = 1024,
    ) -> tuple[str, int, int]:
        """Retry native tool loops on the same retriable provider failures."""

        last_error: BaseException | None = None
        for attempt in range(1, self._max_attempts + 1):
            try:
                return await self._inner.complete_with_tools(
                    system,
                    user,
                    tools,
                    execute_tool,
                    max_tokens=max_tokens,
                )
            except Exception as exc:
                if not is_retriable(exc):
                    raise
                last_error = exc
                if attempt == self._max_attempts:
                    break
                delay = min(
                    self._base_delay_seconds * (2 ** (attempt - 1)) + self._random.uniform(0, 0.5),
                    self._max_delay_seconds,
                )
                logger.warning(
                    "LLM tool call failed (attempt %d/%d), retrying in %.2fs: %s",
                    attempt,
                    self._max_attempts,
                    delay,
                    exc,
                )
                await asyncio.sleep(delay)
        assert last_error is not None
        raise last_error
