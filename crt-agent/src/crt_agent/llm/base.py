"""定义所有模型调用方式都必须实现的接口。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any


class LLMOutputTruncatedError(RuntimeError):
    """The provider stopped generation because the output token budget was exhausted."""


class ToolCallingUnsupportedError(RuntimeError):
    """The selected provider cannot execute native tool calls."""


@dataclass(frozen=True)
class ToolDefinition:
    """Provider-neutral function tool definition."""

    name: str
    description: str
    parameters: Mapping[str, Any] = field(default_factory=dict)


ToolExecutor = Callable[[str, dict[str, Any]], Awaitable[Any]]


class LLMAdapter(ABC):
    """给系统提示和用户输入，返回模型文本与 token 数。"""

    @property
    @abstractmethod
    def model(self) -> str:
        """返回当前使用的模型名。"""

    @abstractmethod
    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
        *,
        json_mode: bool = False,
    ) -> tuple[str, int, int]:
        """返回模型文本、输入 token 数和输出 token 数。"""

    async def complete_with_tools(
        self,
        system: str,
        user: str,
        tools: Sequence[ToolDefinition],
        execute_tool: ToolExecutor,
        max_tokens: int = 1024,
    ) -> tuple[str, int, int]:
        """Run a native tool-calling conversation when supported."""

        _ = (system, user, tools, execute_tool, max_tokens)
        raise ToolCallingUnsupportedError(
            f"Provider adapter {type(self).__name__} does not support native tool calls"
        )
