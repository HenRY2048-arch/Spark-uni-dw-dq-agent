#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
uv run pytest -q
uv run ruff format --check src tests migrations
uv run ruff check src tests migrations
uv run mypy src/crt_agent
