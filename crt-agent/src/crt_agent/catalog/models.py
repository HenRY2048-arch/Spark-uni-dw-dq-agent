"""数据库中的表、Gate、Skill 和血缘关系。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from crt_agent.persistence.database import Base

JSONValue = JSON().with_variant(JSONB(), "postgresql")


def _now() -> datetime:
    return datetime.now(UTC)


class DatasetRecord(Base):
    """一张表的基本信息。"""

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
    """一张表可以使用的其他名称。"""

    __tablename__ = "catalog_dataset_alias"

    alias: Mapped[str] = mapped_column(String(500), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_dataset.dataset_id", ondelete="CASCADE"), index=True
    )
    dataset: Mapped[DatasetRecord] = relationship(back_populates="aliases")


class GateDefinitionRecord(Base):
    """一条 Gate 的基础信息。"""

    __tablename__ = "catalog_gate_definition"

    gate_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(200))
    current_version: Mapped[str] = mapped_column(String(64))

    versions: Mapped[list[GateVersionRecord]] = relationship(
        back_populates="definition", cascade="all, delete-orphan"
    )


class GateVersionRecord(Base):
    """某一版 Gate 的物理身份和可执行算法引用。"""

    __tablename__ = "catalog_gate_version"
    __table_args__ = (UniqueConstraint("gate_id", "version", name="uq_gate_version"),)

    version_id: Mapped[str] = mapped_column(String(300), primary_key=True)
    gate_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_gate_definition.gate_id", ondelete="CASCADE"), index=True
    )
    version: Mapped[str] = mapped_column(String(64))
    algorithm: Mapped[str] = mapped_column(Text)
    active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)

    definition: Mapped[GateDefinitionRecord] = relationship(back_populates="versions")
    datasets: Mapped[list[GateDatasetRecord]] = relationship(
        back_populates="gate_version", cascade="all, delete-orphan"
    )
    semantic_instance: Mapped[GateSemanticInstanceRecord | None] = relationship(
        back_populates="gate_version",
        cascade="all, delete-orphan",
        uselist=False,
    )
    skills: Mapped[list[GateSkillRecord]] = relationship(
        back_populates="gate_version", cascade="all, delete-orphan"
    )


class SemanticTypeRecord(Base):
    """Gate 的解释结构类别，不绑定具体 Gate。"""

    __tablename__ = "semantic_type"

    semantic_type_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    name: Mapped[str] = mapped_column(String(200))
    description: Mapped[str] = mapped_column(Text)
    current_version: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_now, onupdate=_now
    )

    versions: Mapped[list[SemanticTypeVersionRecord]] = relationship(
        back_populates="semantic_type", cascade="all, delete-orphan"
    )


class SemanticTypeVersionRecord(Base):
    """某一版语义类型的槽位定义和通用解释约束。"""

    __tablename__ = "semantic_type_version"
    __table_args__ = (
        UniqueConstraint(
            "semantic_type_id",
            "version",
            name="uq_semantic_type_version",
        ),
    )

    version_id: Mapped[str] = mapped_column(String(200), primary_key=True)
    semantic_type_id: Mapped[str] = mapped_column(
        ForeignKey("semantic_type.semantic_type_id", ondelete="CASCADE"),
        index=True,
    )
    version: Mapped[str] = mapped_column(String(64))
    slot_schema: Mapped[dict[str, Any]] = mapped_column(JSONValue, default=dict)
    status_semantics: Mapped[dict[str, str]] = mapped_column(JSONValue, default=dict)
    known_limitations: Mapped[list[str]] = mapped_column(JSONValue, default=list)
    required_evidence: Mapped[list[str]] = mapped_column(JSONValue, default=list)
    allowed_probe_ids: Mapped[list[str]] = mapped_column(JSONValue, default=list)
    forbidden_inferences: Mapped[list[str]] = mapped_column(JSONValue, default=list)
    active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)

    semantic_type: Mapped[SemanticTypeRecord] = relationship(back_populates="versions")
    instances: Mapped[list[GateSemanticInstanceRecord]] = relationship(
        back_populates="semantic_type_version"
    )


class GateSemanticInstanceRecord(Base):
    """某个 Gate 版本绑定语义类型版本后的具体含义。"""

    __tablename__ = "gate_semantic_instance"

    instance_id: Mapped[str] = mapped_column(String(300), primary_key=True)
    gate_version_id: Mapped[str] = mapped_column(
        ForeignKey("catalog_gate_version.version_id", ondelete="CASCADE"),
        unique=True,
    )
    semantic_type_version_id: Mapped[str] = mapped_column(
        ForeignKey("semantic_type_version.version_id", ondelete="RESTRICT"),
        index=True,
    )
    meaning: Mapped[str] = mapped_column(Text)
    slots: Mapped[dict[str, Any]] = mapped_column(JSONValue, default=dict)
    specific_limitations: Mapped[list[str]] = mapped_column(JSONValue, default=list)
    active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_now, onupdate=_now
    )

    gate_version: Mapped[GateVersionRecord] = relationship(back_populates="semantic_instance")
    semantic_type_version: Mapped[SemanticTypeVersionRecord] = relationship(
        back_populates="instances"
    )


class GateDatasetRecord(Base):
    """某版 Gate 对应哪些主表和影响表。"""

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
    """一个 Skill 的基础信息。"""

    __tablename__ = "catalog_skill"

    skill_name: Mapped[str] = mapped_column(String(200), primary_key=True)
    current_version: Mapped[str] = mapped_column(String(64))

    versions: Mapped[list[SkillVersionRecord]] = relationship(
        back_populates="skill", cascade="all, delete-orphan"
    )


class SkillVersionRecord(Base):
    """某一版 Skill 的文件路径和说明。"""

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
    """某版 Gate 应该使用哪个 Skill。"""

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
    """一条设计血缘或运行血缘关系。"""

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
