"""Read versioned Gate semantics from PostgreSQL."""

from __future__ import annotations

from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.orm import Session, joinedload

from .models import (
    GateDefinitionRecord,
    GateSemanticInstanceRecord,
    GateVersionRecord,
    SemanticTypeVersionRecord,
)


class ResolvedGateSemantic(BaseModel):
    """A database-independent read model consumed by SemanticContext building."""

    model_config = ConfigDict(frozen=True)

    gate_id: str
    gate_version: str
    semantic_type_id: str
    semantic_type_version: str
    meaning: str
    algorithm_ref: str
    slots_schema: dict[str, dict[str, Any]]
    slots: dict[str, Any]
    status_semantics: dict[str, str]
    known_limitations: tuple[str, ...] = ()
    required_evidence: tuple[str, ...] = ()
    allowed_probe_ids: tuple[str, ...] = ()
    forbidden_inferences: tuple[str, ...] = ()


class GateSemanticReader(Protocol):
    """Minimal interface used by SemanticContext construction."""

    def get_gate_semantics(
        self,
        gate_versions: dict[str, str],
    ) -> dict[tuple[str, str], ResolvedGateSemantic]: ...


class SemanticRepository:
    """Exact-version lookup for semantic types and Gate instances."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def get_type_version(
        self,
        semantic_type_id: str,
        version: str,
    ) -> SemanticTypeVersionRecord | None:
        return self._session.scalar(
            select(SemanticTypeVersionRecord)
            .join(SemanticTypeVersionRecord.semantic_type)
            .where(
                SemanticTypeVersionRecord.semantic_type_id == semantic_type_id,
                SemanticTypeVersionRecord.version == version,
                SemanticTypeVersionRecord.active.is_(True),
            )
            .options(joinedload(SemanticTypeVersionRecord.semantic_type))
        )

    def get_gate_semantic(
        self,
        gate_id: str,
        gate_version: str,
    ) -> ResolvedGateSemantic | None:
        return self.get_gate_semantics({gate_id: gate_version}).get((gate_id, gate_version))

    def get_gate_semantics(
        self,
        gate_versions: dict[str, str],
    ) -> dict[tuple[str, str], ResolvedGateSemantic]:
        """Resolve every requested Gate by exact Gate ID and Gate version."""

        if not gate_versions:
            return {}

        requested = set(gate_versions.items())
        records = self._session.scalars(
            select(GateSemanticInstanceRecord)
            .join(GateSemanticInstanceRecord.gate_version)
            .join(GateVersionRecord.definition)
            .where(
                GateVersionRecord.gate_id.in_(set(gate_versions)),
                GateVersionRecord.active.is_(True),
                GateSemanticInstanceRecord.active.is_(True),
            )
            .options(
                joinedload(GateSemanticInstanceRecord.gate_version).joinedload(
                    GateVersionRecord.definition
                ),
                joinedload(GateSemanticInstanceRecord.semantic_type_version).joinedload(
                    SemanticTypeVersionRecord.semantic_type
                ),
            )
        ).unique()

        resolved: dict[tuple[str, str], ResolvedGateSemantic] = {}
        for record in records:
            gate_version = record.gate_version
            key = (gate_version.gate_id, gate_version.version)
            if key not in requested:
                continue
            type_version = record.semantic_type_version
            semantic_type = type_version.semantic_type
            if type_version.semantic_type_id != semantic_type.semantic_type_id:
                continue
            resolved[key] = ResolvedGateSemantic(
                gate_id=gate_version.gate_id,
                gate_version=gate_version.version,
                semantic_type_id=semantic_type.semantic_type_id,
                semantic_type_version=type_version.version,
                meaning=record.meaning,
                algorithm_ref=gate_version.algorithm,
                slots_schema={
                    name: dict(schema) for name, schema in type_version.slot_schema.items()
                },
                slots=dict(record.slots),
                status_semantics=dict(type_version.status_semantics),
                known_limitations=tuple(
                    dict.fromkeys(
                        (
                            *type_version.known_limitations,
                            *record.specific_limitations,
                        )
                    )
                ),
                required_evidence=tuple(type_version.required_evidence),
                allowed_probe_ids=tuple(type_version.allowed_probe_ids),
                forbidden_inferences=tuple(type_version.forbidden_inferences),
            )

        return resolved

    def list_active_gate_semantics(self) -> tuple[ResolvedGateSemantic, ...]:
        gate_versions = {
            row.gate_id: row.version
            for row in self._session.scalars(
                select(GateVersionRecord)
                .join(GateVersionRecord.definition)
                .where(
                    GateVersionRecord.active.is_(True),
                    GateDefinitionRecord.current_version == GateVersionRecord.version,
                )
            )
        }
        return tuple(
            item
            for key, item in sorted(
                self.get_gate_semantics(gate_versions).items(),
                key=lambda pair: pair[0],
            )
        )
