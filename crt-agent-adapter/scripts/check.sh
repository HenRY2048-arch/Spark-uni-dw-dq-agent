#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
uv run pytest -q
uv run ruff format --check src tests
uv run ruff check src tests
uv run mypy src/crt_agent_adapter

