"""扫描目录中的 SKILL.md，并读取每个 Skill 的说明。"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

from .decision import SkillMetadata


@dataclass(frozen=True)
class SkillInfo:
    """从一个 SKILL.md 中读出的名称、描述、状态和正文。"""

    name: str
    description: str
    status: str
    path: Path
    body: str
    metadata: SkillMetadata


class SkillRegistry:
    """保存已经发现的 Skill，并支持按名称查找。"""

    def __init__(self, skills: list[SkillInfo]) -> None:
        self._skills = {skill.name: skill for skill in skills}

    @classmethod
    def discover(cls, root: str | Path) -> SkillRegistry:
        root_path = Path(root)
        if not root_path.is_dir():
            raise ValueError(f"Skill root does not exist: {root_path}")
        skills: list[SkillInfo] = []
        seen: set[str] = set()
        for path in sorted(root_path.glob("*/SKILL.md")):
            skill = parse_skill(path)
            if skill.name in seen:
                raise ValueError(f"Duplicate skill name: {skill.name}")
            seen.add(skill.name)
            skills.append(skill)
        return cls(skills)

    def list(self) -> list[SkillInfo]:
        return sorted(self._skills.values(), key=lambda skill: skill.name)

    def get(self, name: str) -> SkillInfo:
        try:
            return self._skills[name]
        except KeyError as exc:
            raise KeyError(f"Unknown skill: {name}") from exc


def parse_skill(path: Path) -> SkillInfo:
    text = path.read_text(encoding="utf-8")
    if not text.startswith("---\n"):
        raise ValueError(f"Skill must start with YAML frontmatter: {path}")
    try:
        _, frontmatter, body = text.split("---\n", 2)
    except ValueError as exc:
        raise ValueError(f"Skill frontmatter is not closed: {path}") from exc

    payload = yaml.safe_load(frontmatter)
    if not isinstance(payload, dict):
        raise ValueError(f"Skill frontmatter 必须是对象：{path}")
    try:
        metadata = SkillMetadata.model_validate(payload)
    except ValueError as exc:
        raise ValueError(f"Skill metadata 校验失败：{path}: {exc}") from exc
    return SkillInfo(
        name=metadata.name,
        description=metadata.description,
        status=metadata.status,
        path=path.resolve(),
        body=body.strip(),
        metadata=metadata,
    )
