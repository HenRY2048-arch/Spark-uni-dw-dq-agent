"""Catalog 只读 repository 查询。"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from .models import (
    DatasetAliasRecord,
    DatasetRecord,
    GateDefinitionRecord,
    GateVersionRecord,
    LineageEdgeRecord,
    SkillRecord,
)


class DatasetRepository:
    """Dataset 与 alias 查询。"""

    def __init__(self, session: Session) -> None:
        self._session = session

    def get(self, dataset_id: str) -> DatasetRecord | None:
        return self._session.get(DatasetRecord, dataset_id)

    def resolve(self, identity: str) -> DatasetRecord | None:
        direct = self.get(identity)
        if direct is not None:
            return direct
        alias = self._session.get(DatasetAliasRecord, identity)
        return alias.dataset if alias else None


class GateRepository:
    """Gate 定义及版本查询。"""

    def __init__(self, session: Session) -> None:
        self._session = session

    def get(self, gate_id: str, version: str | None = None) -> GateVersionRecord | None:
        definition = self._session.get(GateDefinitionRecord, gate_id)
        if definition is None:
            return None
        selected = version or definition.current_version
        return self._session.scalar(
            select(GateVersionRecord)
            .where(
                GateVersionRecord.gate_id == gate_id,
                GateVersionRecord.version == selected,
            )
            .options(
                selectinload(GateVersionRecord.datasets),
                selectinload(GateVersionRecord.skills),
            )
        )


class SkillRepository:
    """Skill 查询。"""

    def __init__(self, session: Session) -> None:
        self._session = session

    def get(self, skill_name: str) -> SkillRecord | None:
        return self._session.get(SkillRecord, skill_name)


class LineageRepository:
    """lineage 边查询。"""

    def __init__(self, session: Session) -> None:
        self._session = session

    def upstream(self, dataset_id: str, *, kind: str = "planned") -> list[LineageEdgeRecord]:
        return list(
            self._session.scalars(
                select(LineageEdgeRecord).where(
                    LineageEdgeRecord.to_dataset_id == dataset_id,
                    LineageEdgeRecord.kind == kind,
                )
            )
        )
