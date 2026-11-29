"""受控只读 Probe 客户端。"""

from .factory import build_trino_client
from .models import ProbeDefinition, ProbeRequest, ProbeResult
from .provider import ProbeProvider
from .registry import ProbeRegistry
from .trino import TrinoClient, TrinoColumn, TrinoQueryError, TrinoQueryResult

__all__ = [
    "TrinoClient",
    "TrinoColumn",
    "TrinoQueryError",
    "TrinoQueryResult",
    "build_trino_client",
    "ProbeDefinition",
    "ProbeProvider",
    "ProbeRegistry",
    "ProbeRequest",
    "ProbeResult",
]
