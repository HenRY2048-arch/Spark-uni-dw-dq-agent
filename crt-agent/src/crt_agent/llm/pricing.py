"""估算模型调用费用，只用于报告展示。"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ModelPrice:
    """输入和输出各一百万 token 的美元价格。"""

    input_per_million: float
    output_per_million: float


# 价格表刻意保持显式。未知模型返回 ``None``，避免静默套用可能误导的默认价格。
_PRICING: dict[str, ModelPrice] = {
    "claude-haiku-4-5": ModelPrice(0.80, 4.00),
    "claude-haiku-3": ModelPrice(0.25, 1.25),
    "claude-sonnet-4-5": ModelPrice(3.00, 15.00),
    "claude-sonnet-3-7": ModelPrice(3.00, 15.00),
    "claude-sonnet-3-5": ModelPrice(3.00, 15.00),
    "claude-opus-4": ModelPrice(15.00, 75.00),
    "claude-opus-3": ModelPrice(15.00, 75.00),
    "gpt-4o-mini": ModelPrice(0.15, 0.60),
    "gpt-4o": ModelPrice(2.50, 10.00),
    "gpt-4-turbo": ModelPrice(10.00, 30.00),
    "gpt-4": ModelPrice(30.00, 60.00),
    "gpt-3.5-turbo": ModelPrice(0.50, 1.50),
    "o1-mini": ModelPrice(3.00, 12.00),
    "o1": ModelPrice(15.00, 60.00),
    "amazon.nova-pro": ModelPrice(0.80, 3.20),
    "amazon.nova-lite": ModelPrice(0.06, 0.24),
    "amazon.nova-micro": ModelPrice(0.035, 0.14),
    "us.anthropic.claude-haiku-4-5": ModelPrice(0.80, 4.00),
    "us.anthropic.claude-sonnet-4": ModelPrice(3.00, 15.00),
    "us.anthropic.claude-opus-4": ModelPrice(15.00, 75.00),
    "ollama/": ModelPrice(0.0, 0.0),
    "llama": ModelPrice(0.0, 0.0),
    "mistral": ModelPrice(0.0, 0.0),
    "mixtral": ModelPrice(0.0, 0.0),
    "phi": ModelPrice(0.0, 0.0),
    "gemma": ModelPrice(0.0, 0.0),
    "qwen": ModelPrice(0.0, 0.0),
}


def price_for(model: str | None) -> ModelPrice | None:
    """按模型名的前缀查找价格。"""
    if not model:
        return None
    key = model.lower()
    matches = [(prefix, price) for prefix, price in _PRICING.items() if key.startswith(prefix)]
    if not matches:
        return None
    return max(matches, key=lambda item: len(item[0]))[1]


def estimate_cost_usd(
    model: str | None,
    input_tokens: int,
    output_tokens: int,
) -> float | None:
    """计算估算成本；不认识的模型返回 ``None``。"""
    price = price_for(model)
    if price is None:
        return None
    return (
        input_tokens * price.input_per_million + output_tokens * price.output_per_million
    ) / 1_000_000
