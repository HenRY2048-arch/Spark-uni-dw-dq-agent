"""发现自包含的 CRT Agent Skill。"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

_NAME = re.compile(r"^[a-z0-9][a-z0-9-]*$")


@dataclass(frozen=True)
class SkillInfo:
    """一个 ``SKILL.md`` 文件解析后的元数据。"""

    name: str
    description: str
    status: str
    path: Path
    body: str


class SkillRegistry:
    """指定根目录下的只读 Skill 注册表。"""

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
        raise ValueError(f"Skill frontmatter must be an object: {path}")

    name = _required_string(payload, "name", path)
    if not _NAME.fullmatch(name):
        raise ValueError(f"Invalid skill name {name!r}: {path}")
    description = _required_string(payload, "description", path)
    status = str(payload.get("status", "draft"))
    return SkillInfo(
        name=name,
        description=description,
        status=status,
        path=path.resolve(),
        body=body.strip(),
    )


def _required_string(payload: dict[Any, Any], key: str, path: Path) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Skill frontmatter field {key!r} must be a non-empty string: {path}")
    return value.strip()
