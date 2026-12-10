"""定义所有模型调用方式都必须实现的接口。"""

from __future__ import annotations

from abc import ABC, abstractmethod


class LLMOutputTruncatedError(RuntimeError):
    """The provider stopped generation because the output token budget was exhausted."""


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
