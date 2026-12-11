"""Additive external-warehouse adapter for the existing CRT Agent kernel."""

from .contracts import (
    AdapterProfile,
    DatasetSpec,
    GateResultSourceSpec,
    MetricSpec,
    WarehouseKind,
)
from .loader import LoadedProfile, ProfileLoader

__all__ = [
    "AdapterProfile",
    "DatasetSpec",
    "GateResultSourceSpec",
    "LoadedProfile",
    "MetricSpec",
    "ProfileLoader",
    "WarehouseKind",
]

__version__ = "0.1.0"
