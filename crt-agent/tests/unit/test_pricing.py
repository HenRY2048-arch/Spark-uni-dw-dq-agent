from __future__ import annotations

import pytest

from crt_agent.config import AppSettings
from crt_agent.llm.factory import build_llm_from_settings
from crt_agent.llm.pricing import estimate_cost_usd, price_for


def test_known_model_cost_is_estimated():
    assert estimate_cost_usd("gpt-4o-mini", 1_000_000, 0) == pytest.approx(0.15)


def test_unknown_model_cost_is_not_invented():
    assert price_for("unknown-model") is None
    assert estimate_cost_usd("unknown-model", 100, 100) is None


def test_longest_prefix_wins():
    assert price_for("us.anthropic.claude-sonnet-4-v1:0") is not None


def test_settings_can_select_offline_mode():
    settings = AppSettings(_env_file=None, llm_provider="none")
    assert build_llm_from_settings(settings) is None
