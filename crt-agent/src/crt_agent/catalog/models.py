"""Dataset、Gate、Skill 和 lineage 的 Catalog ORM 模型。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from crt_agent.persistence.database import Base


def _now() -> datetime:
    return datetime.now(UTC)


class DatasetRecord(Base):
    """统一 Dataset 主记录。"""

    __tablename__ = "catalog_dataset"

    dataset_id: Mapped[str] = mapped_column(String(200), primary_key=True)
    canonical_name: Mapped[str] = mapped_column(String(200), unique=True, index=True)
    layer: Mapped[str] = mapped_column(String(32), index=True)
    lake_path: Mapped[str] = mapped_column(String(1000), unique=True)
    trino_name: Mapped[str] = mapped_column(String(500), unique=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_now, onupdate=_now
    )

    aliases: Mapped[list[DatasetAliasRecord]] = relationship(
        back_populates="dataset", cascade="all, delete-orphan"
    )


class DatasetAliasRecord(Base):
    """Dataset 的名称别名。"""

    __tablename__ = "catalog_dataset_alias"

    alias: Mapped[str] = mapped_column(String(500), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_dataset.dataset_id", ondelete="CASCADE"), index=True
    )
    dataset: Mapped[DatasetRecord] = relationship(back_populates="aliases")


class GateDefinitionRecord(Base):
    """Gate 的稳定定义。"""

    __tablename__ = "catalog_gate_definition"

    gate_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(200))
    current_version: Mapped[str] = mapped_column(String(64))

    versions: Mapped[list[GateVersionRecord]] = relationship(
        back_populates="definition", cascade="all, delete-orphan"
    )


class GateVersionRecord(Base):
    """Gate 的版本化语义。"""

    __tablename__ = "catalog_gate_version"
    __table_args__ = (UniqueConstraint("gate_id", "version", name="uq_gate_version"),)

    version_id: Mapped[str] = mapped_column(String(300), primary_key=True)
    gate_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_gate_definition.gate_id", ondelete="CASCADE"), index=True
    )
    version: Mapped[str] = mapped_column(String(64))
    meaning: Mapped[str] = mapped_column(Text)
    algorithm: Mapped[str] = mapped_column(Text)
    status_semantics: Mapped[dict[str, Any]] = mapped_column(JSONB, default=dict)
    known_limitations: Mapped[list[str]] = mapped_column(JSONB, default=list)
    required_evidence: Mapped[list[str]] = mapped_column(JSONB, default=list)
    allowed_probe_ids: Mapped[list[str]] = mapped_column(JSONB, default=list)
    forbidden_inferences: Mapped[list[str]] = mapped_column(JSONB, default=list)
    active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)

    definition: Mapped[GateDefinitionRecord] = relationship(back_populates="versions")
    datasets: Mapped[list[GateDatasetRecord]] = relationship(
        back_populates="gate_version", cascade="all, delete-orphan"
    )
    skills: Mapped[list[GateSkillRecord]] = relationship(
        back_populates="gate_version", cascade="all, delete-orphan"
    )


class GateDatasetRecord(Base):
    """Gate 版本与 Dataset 的主表/影响表关系。"""

    __tablename__ = "catalog_gate_dataset"

    version_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_gate_version.version_id", ondelete="CASCADE"),
        primary_key=True,
    )
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_dataset.dataset_id", ondelete="CASCADE"),
        primary_key=True,
    )
    role: Mapped[str] = mapped_column(String(16), primary_key=True)
    ordinal: Mapped[int] = mapped_column(Integer, default=0)

    gate_version: Mapped[GateVersionRecord] = relationship(back_populates="datasets")
    dataset: Mapped[DatasetRecord] = relationship()


class SkillRecord(Base):
    """Skill 的稳定定义。"""

    __tablename__ = "catalog_skill"

    skill_name: Mapped[str] = mapped_column(String(200), primary_key=True)
    current_version: Mapped[str] = mapped_column(String(64))

    versions: Mapped[list[SkillVersionRecord]] = relationship(
        back_populates="skill", cascade="all, delete-orphan"
    )


class SkillVersionRecord(Base):
    """Skill 的版本化内容元数据。"""

    __tablename__ = "catalog_skill_version"
    __table_args__ = (UniqueConstraint("skill_name", "version", name="uq_skill_version"),)

    version_id: Mapped[str] = mapped_column(String(300), primary_key=True)
    skill_name: Mapped[str] = mapped_column(
        ForeignKey("catalog_skill.skill_name", ondelete="CASCADE"), index=True
    )
    version: Mapped[str] = mapped_column(String(64))
    path: Mapped[str] = mapped_column(String(1000))
    status: Mapped[str] = mapped_column(String(32))
    description: Mapped[str] = mapped_column(Text)

    skill: Mapped[SkillRecord] = relationship(back_populates="versions")


class GateSkillRecord(Base):
    """Gate 版本与 Skill 版本的关联。"""

    __tablename__ = "catalog_gate_skill"

    version_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_gate_version.version_id", ondelete="CASCADE"),
        primary_key=True,
    )
    skill_version_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_skill_version.version_id", ondelete="CASCADE"),
        primary_key=True,
    )

    gate_version: Mapped[GateVersionRecord] = relationship(back_populates="skills")
    skill_version: Mapped[SkillVersionRecord] = relationship()


class LineageEdgeRecord(Base):
    """planned 或 observed lineage 边。"""

    __tablename__ = "catalog_lineage_edge"

    edge_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    from_dataset_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_dataset.dataset_id", ondelete="CASCADE"), index=True
    )
    to_dataset_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_dataset.dataset_id", ondelete="CASCADE"), index=True
    )
    kind: Mapped[str] = mapped_column(String(16), index=True)
    basis: Mapped[str] = mapped_column(String(64))
    producer: Mapped[str | None] = mapped_column(String(200), nullable=True)
    observed_at: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source_ref: Mapped[str | None] = mapped_column(String(1000), nullable=True)
