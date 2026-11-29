"""使用有界指数退避重试临时性 LLM 故障。"""

from __future__ import annotations

import asyncio
import logging
import random

from .base import LLMAdapter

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
    """判断异常是否看起来属于临时故障。"""
    text = f"{type(exc).__name__} {exc}".lower()
    return any(pattern in text for pattern in _RETRIABLE_PATTERNS)


class RetryingLLMAdapter(LLMAdapter):
    """为适配器增加固定最大尝试次数。"""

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
    ) -> tuple[str, int, int]:
        last_error: BaseException | None = None
        for attempt in range(1, self._max_attempts + 1):
            try:
                return await self._inner.complete(system, user, max_tokens)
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
