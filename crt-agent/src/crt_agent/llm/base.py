"""与具体 provider 无关的 LLM 接口。"""

from __future__ import annotations

from abc import ABC, abstractmethod


class LLMAdapter(ABC):
    """最小异步补全接口。"""

    @property
    @abstractmethod
    def model(self) -> str:
        """返回当前适配器使用的模型标识。"""

    @abstractmethod
    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
    ) -> tuple[str, int, int]:
        """返回文本、输入 token 数和输出 token 数。"""
