from __future__ import annotations

import pytest

from crt_agent.llm.base import LLMAdapter
from crt_agent.llm.retry import RetryingLLMAdapter


class FlakyAdapter(LLMAdapter):
    def __init__(self) -> None:
        self.calls = 0

    @property
    def model(self) -> str:
        return "test-model"

    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
        *,
        json_mode: bool = False,
    ) -> tuple[str, int, int]:
        _ = (system, user, max_tokens, json_mode)
        self.calls += 1
        if self.calls < 3:
            raise RuntimeError("503 temporarily unavailable")
        return "ok", 3, 2


async def test_retry_returns_after_transient_failures(monkeypatch):
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr("crt_agent.llm.retry.asyncio.sleep", fake_sleep)
    inner = FlakyAdapter()
    adapter = RetryingLLMAdapter(inner, max_attempts=3)

    assert await adapter.complete("system", "user") == ("ok", 3, 2)
    assert inner.calls == 3
    assert len(sleeps) == 2


class PermanentFailure(LLMAdapter):
    @property
    def model(self) -> str:
        return "test-model"

    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
        *,
        json_mode: bool = False,
    ) -> tuple[str, int, int]:
        _ = (system, user, max_tokens, json_mode)
        raise ValueError("invalid request")


async def test_non_retriable_failure_is_not_retried():
    adapter = RetryingLLMAdapter(PermanentFailure(), max_attempts=3)
    with pytest.raises(ValueError, match="invalid request"):
        await adapter.complete("system", "user")
