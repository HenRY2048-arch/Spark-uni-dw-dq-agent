"""Probe plugin boundary compatible with the unchanged CRT Probe node."""

from __future__ import annotations

import importlib
from dataclasses import dataclass
from typing import Any, Protocol

from crt_agent.persistence.object_store import ObjectStore
from crt_agent.providers.probe import CubeProbeCapability, CubeQuery, CubeQueryResult

from .contracts import ProbeBackendSpec
from .loader import LoadedProfile


class SemanticQueryClient(Protocol):
    """Protocol consumed by the existing Cube Probe branch."""

    async def meta(self) -> dict[str, Any]: ...

    async def load(
        self,
        query: CubeQuery,
        *,
        object_store: ObjectStore | None = None,
        raw_ref: str | None = None,
    ) -> CubeQueryResult: ...

    async def close(self) -> None: ...


@dataclass(frozen=True)
class ProbeBinding:
    """Developer-owned Spark query client plus its governed capabilities."""

    client: SemanticQueryClient
    capabilities: tuple[CubeProbeCapability, ...]


@dataclass(frozen=True)
class ProbePluginContext:
    """Stable context passed to one Profile Probe plugin factory."""

    profile: LoadedProfile
    spark: object | None
    options: dict[str, str]


def load_probe_binding(
    spec: ProbeBackendSpec | None,
    *,
    profile: LoadedProfile,
    spark: object | None,
) -> ProbeBinding | None:
    """Load a Profile-provided factory without coupling Core to the plugin."""

    if spec is None:
        return None
    module_name, separator, attribute = spec.entrypoint.partition(":")
    if not separator or not module_name or not attribute:
        raise ValueError("probe_backend.entrypoint must use the form 'package.module:factory'")
    module = importlib.import_module(module_name)
    factory = getattr(module, attribute, None)
    if not callable(factory):
        raise ValueError(f"Probe plugin factory is not callable: {spec.entrypoint}")
    binding = factory(
        ProbePluginContext(
            profile=profile,
            spark=spark,
            options=spec.options,
        )
    )
    if not isinstance(binding, ProbeBinding):
        raise TypeError("Probe plugin factory must return ProbeBinding")
    return binding
