from __future__ import annotations

from dataclasses import replace
from pathlib import Path

from crt_agent.evidence.models import EvidenceCollectionRequest, EvidenceType

from crt_agent_adapter.artifacts import LocalArtifactReader
from crt_agent_adapter.compiler import compile_profile
from crt_agent_adapter.evidence import (
    ProfileGateEvidenceSource,
    ProfileSemanticEvidenceSource,
)
from crt_agent_adapter.loader import ProfileLoader

PROFILE = Path(__file__).resolve().parents[1] / "profiles" / "example_spark_lakehouse"


def test_example_profile_compiles_to_existing_crt_contracts(tmp_path: Path) -> None:
    loaded = ProfileLoader.load(PROFILE)
    compiled = compile_profile(replace(loaded, generated_dir=tmp_path))

    assert compiled.datasets.dataset_ids == ("ext.orders", "ext.payments")
    assert [gate.gate_id for gate in compiled.semantic_catalog.gates] == ["EXT-PAY-001"]
    assert compiled.planned_lineage_path.is_file()
    assert compiled.manifest_path.is_file()


async def test_external_gate_and_metric_sources_are_normalized(tmp_path: Path) -> None:
    loaded = ProfileLoader.load(PROFILE)
    compiled = compile_profile(replace(loaded, generated_dir=tmp_path))
    request = EvidenceCollectionRequest(
        case_id="case-external",
        collection_id="collection-external",
        gate_run_id="ext-gate-demo",
        target_dt="2026-12-11",
    )

    gate_result = await ProfileGateEvidenceSource(
        compiled,
        artifact_reader=LocalArtifactReader(),
    ).collect(request)
    semantic_result = await ProfileSemanticEvidenceSource(compiled).collect(request)

    gate_items = [item for item in gate_result.items if item.evidence_type == EvidenceType.GATE]
    assert len(gate_items) == 2
    finding = next(item for item in gate_items if item.subtype == "finding")
    assert finding.payload["gate_id"] == "EXT-PAY-001"
    assert finding.payload["primary_dataset_id"] == "ext.payments"

    metrics = [item for item in semantic_result.items if item.subtype == "metric_definition"]
    assert len(metrics) == 1
    assert metrics[0].payload["metric_id"].endswith("order_conversion_rate")
