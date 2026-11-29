"""Gate artifact 读取器与 Provider facade。"""

from .artifact_reader import GateArtifactReader
from .dataset_resolver import (
    EmptyGateDatasetResolver,
    GateDatasetResolver,
    PlannedGateDatasetResolver,
)
from .factory import build_gate_artifact_reader, build_gate_ops_reader, build_gate_provider
from .manifest_models import GateManifestRecord, PartitionStatusRecord
from .models import GateItemArtifact, GateReportArtifact
from .ops_reader import GateOpsReader
from .provider import GateProvider
from .provider_models import (
    DatasetReference,
    EvidenceIssue,
    GateEvidenceRequest,
    GateEvidenceResult,
    GateFindingEvidence,
    GateIntegrity,
    GateSourceBundle,
)

__all__ = [
    "GateArtifactReader",
    "DatasetReference",
    "EmptyGateDatasetResolver",
    "EvidenceIssue",
    "GateDatasetResolver",
    "GateEvidenceRequest",
    "GateEvidenceResult",
    "GateFindingEvidence",
    "GateIntegrity",
    "GateSourceBundle",
    "PlannedGateDatasetResolver",
    "build_gate_artifact_reader",
    "build_gate_ops_reader",
    "build_gate_provider",
    "GateItemArtifact",
    "GateManifestRecord",
    "GateOpsReader",
    "GateProvider",
    "GateReportArtifact",
    "PartitionStatusRecord",
]
