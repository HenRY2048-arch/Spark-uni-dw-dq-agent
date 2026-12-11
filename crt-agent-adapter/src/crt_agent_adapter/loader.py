"""Load one adapter profile and resolve relative paths."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from .contracts import AdapterProfile, MetricSpec

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


@dataclass(frozen=True)
class LoadedProfile:
    """Profile plus paths resolved against the profile directory."""

    root: Path
    profile: AdapterProfile
    semantic_catalog_path: Path
    metrics_path: Path | None
    skills_dir: Path | None
    generated_dir: Path

    def gate_artifact_path(self, gate_run_id: str) -> str:
        raw = self.profile.gate_results.path_for(gate_run_id)
        path = Path(raw)
        return str(path if path.is_absolute() else self.root / path)

    def metric_specs(self) -> tuple[MetricSpec, ...]:
        if self.metrics_path is None:
            return ()
        payload = _load_yaml(self.metrics_path)
        if isinstance(payload, dict):
            payload = payload.get("metrics")
        if not isinstance(payload, list):
            raise ValueError("metrics file must contain a list or {metrics: [...]}")
        try:
            return tuple(MetricSpec.model_validate(item) for item in payload)
        except ValidationError as exc:
            raise ValueError(f"Invalid metric definition: {exc}") from exc


class ProfileLoader:
    """Discover and validate declarative external warehouse profiles."""

    @staticmethod
    def load(path: str | Path) -> LoadedProfile:
        profile_path = Path(path).expanduser().resolve()
        if profile_path.is_dir():
            profile_path = profile_path / "profile.yaml"
        if not profile_path.is_file():
            raise ValueError(f"Adapter profile not found: {profile_path}")

        payload = _load_yaml(profile_path)
        if not isinstance(payload, dict):
            raise ValueError("Profile root must be an object")
        payload = _expand_env(payload)
        try:
            profile = AdapterProfile.model_validate(payload)
        except ValidationError as exc:
            raise ValueError(f"Invalid adapter profile: {exc}") from exc

        root = profile_path.parent
        semantic_path = _resolve(root, profile.semantic_catalog_path)
        metrics_path = _resolve_optional(root, profile.metrics_path)
        skills_dir = _resolve_optional(root, profile.agent.skills_dir)
        generated_dir = _resolve(root, profile.agent.generated_dir)
        return LoadedProfile(
            root=root,
            profile=profile,
            semantic_catalog_path=semantic_path,
            metrics_path=metrics_path,
            skills_dir=skills_dir,
            generated_dir=generated_dir,
        )


def _load_yaml(path: Path) -> Any:
    try:
        return yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ValueError(f"File not found: {path}") from exc
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid YAML in {path}: {exc}") from exc


def _resolve(root: Path, value: Path) -> Path:
    path = value.expanduser()
    return path.resolve() if path.is_absolute() else (root / path).resolve()


def _resolve_optional(root: Path, value: Path | None) -> Path | None:
    return None if value is None else _resolve(root, value)


def _expand_env(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _expand_env(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_expand_env(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_expand_env(item) for item in value)
    if isinstance(value, str):

        def replace(match: re.Match[str]) -> str:
            name = match.group(1)
            if name not in os.environ:
                raise ValueError(f"Required environment variable is not set: {name}")
            return os.environ[name]

        return _ENV_PATTERN.sub(replace, value)
    return value
