from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from crt_agent.llm.base import LLMOutputTruncatedError
from crt_agent.llm.openai import OpenAIAdapter


class _FakeCompletions:
    def __init__(self, finish_reason: str) -> None:
        self.finish_reason = finish_reason
        self.calls: list[dict[str, Any]] = []

    async def create(self, **kwargs: Any) -> object:
        self.calls.append(kwargs)
        return SimpleNamespace(
            choices=[
                SimpleNamespace(
                    finish_reason=self.finish_reason,
                    message=SimpleNamespace(content='{"ok":true}'),
                )
            ],
            usage=SimpleNamespace(prompt_tokens=3, completion_tokens=2),
        )


async def test_openai_adapter_uses_json_mode() -> None:
    completions = _FakeCompletions("stop")
    adapter = _adapter(completions)

    text, prompt_tokens, completion_tokens = await adapter.complete(
        "system",
        "user",
        json_mode=True,
    )

    assert text == '{"ok":true}'
    assert (prompt_tokens, completion_tokens) == (3, 2)
    assert completions.calls[0]["response_format"] == {"type": "json_object"}


async def test_openai_adapter_rejects_truncated_output() -> None:
    adapter = _adapter(_FakeCompletions("length"))

    with pytest.raises(LLMOutputTruncatedError, match="max_tokens"):
        await adapter.complete("system", "user", json_mode=True)


def _adapter(completions: _FakeCompletions) -> OpenAIAdapter:
    adapter = object.__new__(OpenAIAdapter)
    adapter._model = "deepseek-flash"
    adapter._client = SimpleNamespace(
        chat=SimpleNamespace(completions=completions),
    )
    return adapter
