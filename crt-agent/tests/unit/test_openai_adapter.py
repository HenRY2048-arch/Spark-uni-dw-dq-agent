from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from crt_agent.llm.base import LLMOutputTruncatedError, ToolDefinition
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


class _ToolCompletions:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def create(self, **kwargs: Any) -> object:
        self.calls.append(kwargs)
        if len(self.calls) == 1:
            message = SimpleNamespace(
                content=None,
                tool_calls=[
                    SimpleNamespace(
                        id="call-1",
                        function=SimpleNamespace(
                            name="search_history_cases",
                            arguments='{"query":"跨会话 enter","max_cases":2}',
                        ),
                    )
                ],
            )
        else:
            message = SimpleNamespace(
                content='{"claims":[],"recommendations":[]}',
                tool_calls=None,
            )
        return SimpleNamespace(
            choices=[SimpleNamespace(finish_reason="stop", message=message)],
            usage=SimpleNamespace(prompt_tokens=4, completion_tokens=3),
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


async def test_openai_adapter_executes_native_tool_calls() -> None:
    completions = _ToolCompletions()
    adapter = _adapter(completions)
    executed: list[tuple[str, dict[str, Any]]] = []

    async def execute(name: str, arguments: dict[str, Any]) -> object:
        executed.append((name, arguments))
        return {"cases": [{"history_case_id": "history-1"}]}

    text, prompt_tokens, completion_tokens = await adapter.complete_with_tools(
        "system",
        "user",
        (
            ToolDefinition(
                name="search_history_cases", description="search", parameters={"type": "object"}
            ),
        ),
        execute,
    )

    assert text == '{"claims":[],"recommendations":[]}'
    assert (prompt_tokens, completion_tokens) == (8, 6)
    assert executed == [("search_history_cases", {"query": "跨会话 enter", "max_cases": 2})]
    assert completions.calls[1]["messages"][-1]["role"] == "tool"
    assert "history-1" in completions.calls[1]["messages"][-1]["content"]


def _adapter(completions: _FakeCompletions) -> OpenAIAdapter:
    adapter = object.__new__(OpenAIAdapter)
    adapter._model = "deepseek-flash"
    adapter._client = SimpleNamespace(
        chat=SimpleNamespace(completions=completions),
    )
    return adapter
