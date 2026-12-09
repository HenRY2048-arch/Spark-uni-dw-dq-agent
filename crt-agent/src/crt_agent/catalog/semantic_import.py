"""Idempotent import of CRT semantic content and Gate metadata."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import delete
from sqlalchemy.orm import Session

from crt_agent.providers.lineage.models import PlannedLineageArtifact

from .models import (
    DatasetAliasRecord,
    DatasetRecord,
    GateDatasetRecord,
    GateDefinitionRecord,
    GateSemanticInstanceRecord,
    GateVersionRecord,
    SemanticTypeRecord,
    SemanticTypeVersionRecord,
)
from .semantic_catalog import SemanticCatalogDefinition, gate_version_id, semantic_version_id


@dataclass(frozen=True)
class SemanticImportSummary:
    """Counts of entities represented by one complete import unit."""

    datasets: int
    gate_definitions: int
    gate_versions: int
    semantic_types: int
    semantic_type_versions: int
    gate_semantic_instances: int


def load_planned_lineage(path: str | Path) -> PlannedLineageArtifact:
    """Load the current canonical planned lineage without touching the database."""

    lineage_path = Path(path)
    try:
        payload = json.loads(lineage_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ValueError(f"Planned lineage file not found: {lineage_path}") from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid planned lineage JSON in {lineage_path}: {exc}") from exc
    return PlannedLineageArtifact.model_validate(payload)


def import_semantic_catalog(
    session: Session,
    catalog: SemanticCatalogDefinition,
    lineage: PlannedLineageArtifact,
) -> SemanticImportSummary:
    """Import datasets, Gate metadata and semantic instances in one transaction.

    The function is idempotent: stable identities are updated in place and Gate
    dataset mappings are replaced within the current transaction.
    """

    validate_catalog_against_lineage(catalog, lineage)
    _import_datasets(session, lineage)
    _import_gate_metadata(session, catalog, lineage)
    _import_semantic_types(session, catalog)
    _import_gate_instances(session, catalog)
    session.flush()
    return SemanticImportSummary(
        datasets=len(lineage.datasets),
        gate_definitions=len(catalog.gates),
        gate_versions=len(catalog.gates),
        semantic_types=len(catalog.semantic_types),
        semantic_type_versions=len(catalog.semantic_type_versions),
        gate_semantic_instances=len(catalog.gates),
    )


def validate_catalog_against_lineage(
    catalog: SemanticCatalogDefinition,
    lineage: PlannedLineageArtifact,
) -> None:
    """Ensure semantic Gate metadata agrees with planned lineage mappings."""

    catalog_gate_ids = {gate.gate_id for gate in catalog.gates}
    lineage_gate_ids = set(lineage.gate_tables)
    if catalog_gate_ids != lineage_gate_ids:
        missing = sorted(lineage_gate_ids - catalog_gate_ids)
        extra = sorted(catalog_gate_ids - lineage_gate_ids)
        raise ValueError(f"Gate semantic/lineage set mismatch: missing={missing}, extra={extra}")

    for gate in catalog.gates:
        mapping = lineage.gate_tables[gate.gate_id]
        if mapping.primary != gate.primary_dataset_id:
            raise ValueError(
                f"Primary dataset mismatch for {gate.gate_id}: "
                f"catalog={gate.primary_dataset_id!r}, lineage={mapping.primary!r}"
            )
        if set(mapping.affected) != set(gate.affected_dataset_ids):
            raise ValueError(
                f"Affected dataset mismatch for {gate.gate_id}: "
                f"catalog={gate.affected_dataset_ids!r}, lineage={mapping.affected!r}"
            )


def _import_datasets(session: Session, lineage: PlannedLineageArtifact) -> None:
    for dataset_id, definition in lineage.datasets.items():
        record = session.get(DatasetRecord, dataset_id)
        if record is None:
            record = DatasetRecord(
                dataset_id=dataset_id,
                canonical_name=definition.canonical_name,
                layer=definition.layer,
                lake_path=definition.lake_path,
                trino_name=definition.trino_name,
            )
            session.add(record)
        else:
            record.canonical_name = definition.canonical_name
            record.layer = definition.layer
            record.lake_path = definition.lake_path
            record.trino_name = definition.trino_name

        for alias in definition.aliases:
            alias_record = session.get(DatasetAliasRecord, alias)
            if alias_record is None:
                session.add(DatasetAliasRecord(alias=alias, dataset_id=dataset_id))
            elif alias_record.dataset_id != dataset_id:
                raise ValueError(
                    f"Dataset alias {alias!r} already belongs to "
                    f"{alias_record.dataset_id!r}, not {dataset_id!r}"
                )
    session.flush()


def _import_gate_metadata(
    session: Session,
    catalog: SemanticCatalogDefinition,
    lineage: PlannedLineageArtifact,
) -> None:
    for gate in catalog.gates:
        mapping = lineage.gate_tables.get(gate.gate_id)
        if mapping is None:
            raise ValueError(f"Gate is missing from planned lineage: {gate.gate_id}")

        definition = session.get(GateDefinitionRecord, gate.gate_id)
        if definition is None:
            definition = GateDefinitionRecord(
                gate_id=gate.gate_id,
                name=gate.name,
                current_version=gate.gate_version,
            )
            session.add(definition)
        else:
            definition.name = gate.name
            definition.current_version = gate.gate_version

        version = session.get(GateVersionRecord, gate.gate_version_id)
        if version is None:
            version = GateVersionRecord(
                version_id=gate.gate_version_id,
                gate_id=gate.gate_id,
                version=gate.gate_version,
                algorithm=gate.algorithm_ref,
                active=gate.active,
            )
            session.add(version)
        else:
            version.algorithm = gate.algorithm_ref
            version.active = gate.active

        session.execute(
            delete(GateDatasetRecord).where(GateDatasetRecord.version_id == gate.gate_version_id)
        )
        session.add(
            GateDatasetRecord(
                version_id=gate.gate_version_id,
                dataset_id=mapping.primary,
                role="primary",
                ordinal=0,
            )
        )
        for ordinal, dataset_id in enumerate(mapping.affected, start=1):
            session.add(
                GateDatasetRecord(
                    version_id=gate.gate_version_id,
                    dataset_id=dataset_id,
                    role="affected",
                    ordinal=ordinal,
                )
            )
    session.flush()


def _import_semantic_types(
    session: Session,
    catalog: SemanticCatalogDefinition,
) -> None:
    for semantic_type in catalog.semantic_types:
        record = session.get(SemanticTypeRecord, semantic_type.semantic_type_id)
        if record is None:
            record = SemanticTypeRecord(
                semantic_type_id=semantic_type.semantic_type_id,
                name=semantic_type.name,
                description=semantic_type.description,
                current_version=semantic_type.current_version,
            )
            session.add(record)
        else:
            record.name = semantic_type.name
            record.description = semantic_type.description
            record.current_version = semantic_type.current_version
    session.flush()

    for type_version in catalog.semantic_type_versions:
        version_record = session.get(SemanticTypeVersionRecord, type_version.version_id)
        values = {
            "semantic_type_id": type_version.semantic_type_id,
            "version": type_version.version,
            "slot_schema": {
                name: definition.model_dump(mode="json")
                for name, definition in type_version.slot_schema.items()
            },
            "status_semantics": type_version.status_semantics,
            "known_limitations": list(type_version.known_limitations),
            "required_evidence": list(type_version.required_evidence),
            "allowed_probe_ids": list(type_version.allowed_probe_ids),
            "forbidden_inferences": list(type_version.forbidden_inferences),
            "active": type_version.active,
        }
        if version_record is None:
            session.add(
                SemanticTypeVersionRecord(
                    version_id=semantic_version_id(
                        type_version.semantic_type_id,
                        type_version.version,
                    ),
                    **values,
                )
            )
        else:
            for field, value in values.items():
                setattr(version_record, field, value)
    session.flush()


def _import_gate_instances(
    session: Session,
    catalog: SemanticCatalogDefinition,
) -> None:
    for gate in catalog.gates:
        record = session.get(GateSemanticInstanceRecord, gate.gate_version_id)
        values = {
            "gate_version_id": gate.gate_version_id,
            "semantic_type_version_id": semantic_version_id(
                gate.semantic_type_id,
                gate.semantic_type_version,
            ),
            "meaning": gate.meaning,
            "slots": gate.slots,
            "specific_limitations": list(gate.specific_limitations),
            "active": gate.active,
        }
        if record is None:
            session.add(
                GateSemanticInstanceRecord(
                    instance_id=gate_version_id(gate.gate_id, gate.gate_version),
                    **values,
                )
            )
        else:
            for field, value in values.items():
                setattr(record, field, value)
