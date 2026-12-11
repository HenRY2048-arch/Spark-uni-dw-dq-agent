"""Compile adapter profiles into existing CRT catalog and lineage contracts."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import yaml
from crt_agent.catalog.semantic_catalog import SemanticCatalogDefinition
from crt_agent.catalog.semantic_import import (
    import_semantic_catalog,
    validate_catalog_against_lineage,
)
from crt_agent.config import AppSettings
from crt_agent.persistence import Database
from crt_agent.providers.lineage.models import (
    DatasetDefinition,
    GateTableMapping,
    PlannedLineageArtifact,
)
from pydantic import ValidationError

from .catalog import DatasetCatalog
from .loader import LoadedProfile


@dataclass(frozen=True)
class CompiledProfile:
    """Validated Profile with generated CRT-compatible artifacts."""

    loaded: LoadedProfile
    datasets: DatasetCatalog
    semantic_catalog: SemanticCatalogDefinition
    planned_lineage: PlannedLineageArtifact
    planned_lineage_path: Path
    manifest_path: Path


def compile_profile(loaded: LoadedProfile) -> CompiledProfile:
    """Validate all profile references and write generated lineage/manifest files."""

    semantic_catalog = load_semantic_catalog(loaded.semantic_catalog_path)
    datasets = DatasetCatalog(loaded.profile.datasets)
    planned = _build_planned_lineage(loaded, semantic_catalog)
    validate_catalog_against_lineage(semantic_catalog, planned)

    loaded.generated_dir.mkdir(parents=True, exist_ok=True)
    planned_path = loaded.generated_dir / "planned_lineage.json"
    planned_path.write_text(
        json.dumps(planned.model_dump(mode="json"), ensure_ascii=False, indent=2, sort_keys=True)
        + "\n",
        encoding="utf-8",
    )

    manifest = _adapter_manifest(loaded, planned, semantic_catalog)
    manifest_path = loaded.generated_dir / "adapter_manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return CompiledProfile(
        loaded=loaded,
        datasets=datasets,
        semantic_catalog=semantic_catalog,
        planned_lineage=planned,
        planned_lineage_path=planned_path,
        manifest_path=manifest_path,
    )


def install_semantics(compiled: CompiledProfile, settings: AppSettings) -> int:
    """Import external Gate metadata and semantics into the existing CRT database."""

    database = Database(settings.database_url.get_secret_value())
    try:
        with database.session() as session:
            summary = import_semantic_catalog(
                session,
                compiled.semantic_catalog,
                compiled.planned_lineage,
            )
    finally:
        database.dispose()
    return cast(int, summary.gate_semantic_instances)


def load_semantic_catalog(path: Path) -> SemanticCatalogDefinition:
    try:
        payload: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ValueError(f"Semantic catalog not found: {path}") from exc
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid semantic catalog YAML in {path}: {exc}") from exc
    try:
        return SemanticCatalogDefinition.model_validate(payload)
    except ValidationError as exc:
        raise ValueError(f"Invalid external semantic catalog: {exc}") from exc


def _build_planned_lineage(
    loaded: LoadedProfile,
    semantic_catalog: SemanticCatalogDefinition,
) -> PlannedLineageArtifact:
    known = {dataset.dataset_id for dataset in loaded.profile.datasets}
    datasets = {
        dataset.dataset_id: DatasetDefinition(
            layer=dataset.layer,
            canonical_name=dataset.dataset_id,
            aliases=list(dataset.aliases),
            lake_path=dataset.locator,
            trino_name=dataset.catalog or dataset.locator,
        )
        for dataset in loaded.profile.datasets
    }
    edges = {
        dataset.dataset_id: list(dataset.depends_on)
        for dataset in loaded.profile.datasets
        if dataset.depends_on
    }
    gate_tables: dict[str, GateTableMapping] = {}
    for gate in semantic_catalog.gates:
        if gate.primary_dataset_id not in known:
            raise ValueError(
                f"Gate {gate.gate_id} references unknown primary Dataset "
                f"{gate.primary_dataset_id!r}"
            )
        unknown_affected = sorted(set(gate.affected_dataset_ids) - known)
        if unknown_affected:
            raise ValueError(
                f"Gate {gate.gate_id} references unknown affected Datasets: {unknown_affected}"
            )
        gate_tables[gate.gate_id] = GateTableMapping(
            primary=gate.primary_dataset_id,
            affected=list(gate.affected_dataset_ids),
        )
    return PlannedLineageArtifact(
        schema_version="1.0",
        lineage_type="planned",
        datasets=datasets,
        edges=edges,
        gate_tables=gate_tables,
    )


def _adapter_manifest(
    loaded: LoadedProfile,
    planned: PlannedLineageArtifact,
    semantic_catalog: SemanticCatalogDefinition,
) -> dict[str, Any]:
    body = {
        "profile_id": loaded.profile.profile_id,
        "profile_schema_version": loaded.profile.schema_version,
        "domain": loaded.profile.domain,
        "warehouse_kind": loaded.profile.warehouse.kind.value,
        "dataset_count": len(planned.datasets),
        "gate_count": len(semantic_catalog.gates),
        "semantic_type_count": len(semantic_catalog.semantic_types),
        "metric_count": len(loaded.metric_specs()),
    }
    material = json.dumps(body, ensure_ascii=False, sort_keys=True)
    return {
        **body,
        "catalog_hash": hashlib.sha256(material.encode()).hexdigest(),
    }
