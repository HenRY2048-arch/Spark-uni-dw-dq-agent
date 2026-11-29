"""根据 provider-neutral 配置创建 LLM 适配器。"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from .base import LLMAdapter
from .retry import RetryingLLMAdapter

if TYPE_CHECKING:
    from crt_agent.config import AppSettings


def build_llm_adapter(
    provider: str,
    *,
    model: str | None = None,
    api_key: str | None = None,
    base_url: str | None = None,
    ollama_base_url: str = "http://localhost:11434",
    max_attempts: int = 3,
) -> LLMAdapter | None:
    """创建指定 provider，并添加有界重试。"""
    name = provider.lower().strip()
    if name == "none":
        return None

    if name == "openai":
        from .openai import OpenAIAdapter

        inner: LLMAdapter = OpenAIAdapter(
            model=model or "gpt-4o-mini",
            api_key=api_key,
            base_url=base_url,
        )
    elif name == "deepseek":
        from .openai import OpenAIAdapter

        inner = OpenAIAdapter(
            model=model or "deepseek-chat",
            api_key=api_key or os.environ.get("DEEPSEEK_API_KEY"),
            base_url=base_url
            or os.environ.get(
                "DEEPSEEK_BASE_URL",
                "https://api.deepseek.com",
            ),
        )
    elif name == "anthropic":
        from .anthropic import AnthropicAdapter

        inner = AnthropicAdapter(
            model=model or "claude-haiku-4-5-20251001",
            api_key=api_key,
        )
    elif name == "ollama":
        from .ollama import OllamaAdapter

        inner = OllamaAdapter(
            model=model or "llama3.2",
            base_url=ollama_base_url,
        )
    elif name == "bedrock":
        from .bedrock import BedrockAdapter

        inner = BedrockAdapter(model=model)
    else:
        raise ValueError(
            f"Unsupported LLM provider {provider!r}; "
            "expected none|openai|deepseek|anthropic|ollama|bedrock"
        )

    return RetryingLLMAdapter(inner, max_attempts=max_attempts)


def build_llm_from_settings(settings: AppSettings) -> LLMAdapter | None:
    """根据应用配置创建适配器，同时不暴露敏感值。"""
    provider = settings.llm_provider.lower().strip()
    if provider == "openai":
        api_key = (
            settings.openai_api_key.get_secret_value()
            if settings.openai_api_key is not None
            else None
        )
        base_url = settings.llm_base_url
    elif provider == "deepseek":
        api_key = (
            settings.deepseek_api_key.get_secret_value()
            if settings.deepseek_api_key is not None
            else None
        )
        base_url = settings.llm_base_url or settings.deepseek_base_url
    elif provider == "anthropic":
        api_key = (
            settings.anthropic_api_key.get_secret_value()
            if settings.anthropic_api_key is not None
            else None
        )
        base_url = None
    else:
        api_key = None
        base_url = settings.llm_base_url

    return build_llm_adapter(
        provider,
        model=settings.llm_model,
        api_key=api_key,
        base_url=base_url,
        ollama_base_url=settings.ollama_base_url,
        max_attempts=settings.llm_max_attempts,
    )
