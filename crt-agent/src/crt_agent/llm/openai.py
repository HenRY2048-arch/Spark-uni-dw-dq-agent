"""调用 OpenAI 或兼容 OpenAI 接口的模型服务。"""

from __future__ import annotations

import json
import os
from collections.abc import Sequence
from typing import Any, cast

from .base import (
    LLMAdapter,
    LLMOutputTruncatedError,
    ToolDefinition,
    ToolExecutor,
)


class OpenAIAdapter(LLMAdapter):
    """通过 OpenAI SDK 发送聊天请求。"""

    def __init__(
        self,
        model: str = "gpt-4o-mini",
        api_key: str | None = None,
        base_url: str | None = None,
    ) -> None:
        try:
            from openai import AsyncOpenAI
        except ImportError as exc:
            raise RuntimeError(
                "OpenAI support requires the 'llm' extra: pip install 'crt-agent[llm]'"
            ) from exc

        self._model = model
        resolved_api_key = api_key or os.environ.get("OPENAI_API_KEY")
        if base_url:
            self._client = AsyncOpenAI(api_key=resolved_api_key, base_url=base_url)
        else:
            self._client = AsyncOpenAI(api_key=resolved_api_key)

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
        messages = cast(
            Any,
            [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
        )
        if json_mode:
            response = await self._client.chat.completions.create(
                model=self._model,
                max_tokens=max_tokens,
                messages=messages,
                response_format={"type": "json_object"},
            )
        else:
            response = await self._client.chat.completions.create(
                model=self._model,
                max_tokens=max_tokens,
                messages=messages,
            )
        choice = response.choices[0]
        if choice.finish_reason == "length":
            raise LLMOutputTruncatedError("model output reached max_tokens")
        text = choice.message.content or ""
        usage = response.usage
        return (
            text,
            usage.prompt_tokens if usage else 0,
            usage.completion_tokens if usage else 0,
        )

    async def complete_with_tools(
        self,
        system: str,
        user: str,
        tools: Sequence[ToolDefinition],
        execute_tool: ToolExecutor,
        max_tokens: int = 1024,
    ) -> tuple[str, int, int]:
        """Run an OpenAI-compatible native function-calling loop."""

        messages: list[dict[str, Any]] = [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ]
        tool_payload = [
            {
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": dict(tool.parameters),
                },
            }
            for tool in tools
        ]
        prompt_tokens = 0
        completion_tokens = 0
        last_text = ""

        for _ in range(5):
            response = await self._client.chat.completions.create(
                model=self._model,
                max_tokens=max_tokens,
                messages=cast(Any, messages),
                tools=cast(Any, tool_payload),
                tool_choice="auto",
            )
            usage = response.usage
            prompt_tokens += usage.prompt_tokens if usage else 0
            completion_tokens += usage.completion_tokens if usage else 0
            choice = response.choices[0]
            if choice.finish_reason == "length":
                raise LLMOutputTruncatedError("model output reached max_tokens")

            message = choice.message
            last_text = message.content or ""
            tool_calls = getattr(message, "tool_calls", None) or ()
            if not tool_calls:
                return last_text, prompt_tokens, completion_tokens

            assistant_tool_calls: list[dict[str, Any]] = []
            for call in tool_calls:
                function = getattr(call, "function", None)
                name = getattr(function, "name", "")
                arguments = getattr(function, "arguments", "{}")
                assistant_tool_calls.append(
                    {
                        "id": call.id,
                        "type": "function",
                        "function": {"name": name, "arguments": arguments},
                    }
                )
            messages.append(
                {
                    "role": "assistant",
                    "content": last_text or None,
                    "tool_calls": assistant_tool_calls,
                }
            )

            for call in tool_calls:
                function = getattr(call, "function", None)
                name = getattr(function, "name", "")
                raw_arguments = getattr(function, "arguments", "{}")
                try:
                    arguments = json.loads(raw_arguments or "{}")
                    if not isinstance(arguments, dict):
                        raise ValueError("tool arguments must be an object")
                    tool_result = await execute_tool(name, arguments)
                    content = json.dumps(tool_result, ensure_ascii=False, default=str)
                except Exception as exc:
                    content = json.dumps(
                        {"error": f"{type(exc).__name__}: {exc}"},
                        ensure_ascii=False,
                    )
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call.id,
                        "content": content,
                    }
                )

        raise ValueError("model exceeded the native tool-call round limit")
