"""执行预先登记好的只读检查。"""

from .cube import CubeClient, CubeProbeError
from .cube_capabilities import CUBE_PROBE_CAPABILITIES, cube_capability_by_id
from .cube_factory import build_cube_client
from .cube_models import CubeFilter, CubeQuery, CubeQueryResult, CubeTimeDimension
from .factory import build_trino_client
from .models import CubeProbeCapability, ProbeDefinition, ProbeRequest, ProbeResult
from .provider import ProbeProvider
from .registry import ProbeRegistry
from .trino import TrinoClient, TrinoColumn, TrinoQueryError, TrinoQueryResult

__all__ = [
    "CubeClient",
    "CUBE_PROBE_CAPABILITIES",
    "CubeFilter",
    "CubeProbeError",
    "CubeQuery",
    "CubeQueryResult",
    "CubeProbeCapability",
    "CubeTimeDimension",
    "TrinoClient",
    "TrinoColumn",
    "TrinoQueryError",
    "TrinoQueryResult",
    "build_trino_client",
    "build_cube_client",
    "cube_capability_by_id",
    "ProbeDefinition",
    "ProbeProvider",
    "ProbeRegistry",
    "ProbeRequest",
    "ProbeResult",
]
