from __future__ import annotations

import pytest

from crt_agent.analysis.skill_registry import SkillRegistry
from crt_agent.evidence.models import EvidenceType


def test_skill_registry_discovers_and_sorts(tmp_path):
    for name in ("beta", "alpha"):
        directory = tmp_path / name
        directory.mkdir()
        (directory / "SKILL.md").write_text(
            (
                f"---\nname: {name}\ndescription: test skill\nstatus: active\n"
                "required_evidence:\n  - runtime\n---\n\n# Body\n"
            ),
            encoding="utf-8",
        )

    registry = SkillRegistry.discover(tmp_path)
    assert [skill.name for skill in registry.list()] == ["alpha", "beta"]
    assert registry.get("alpha").description == "test skill"
    assert registry.get("alpha").metadata.required_evidence == [EvidenceType.RUNTIME]


def test_skill_registry_rejects_duplicate_names(tmp_path):
    for directory_name in ("one", "two"):
        directory = tmp_path / directory_name
        directory.mkdir()
        (directory / "SKILL.md").write_text(
            "---\nname: duplicate\nstatus: active\ndescription: test\n---\nbody\n",
            encoding="utf-8",
        )

    with pytest.raises(ValueError, match="Duplicate skill name"):
        SkillRegistry.discover(tmp_path)
