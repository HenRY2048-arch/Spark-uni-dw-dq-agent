from __future__ import annotations

import json

from crt_agent.providers.runtime.generator_manifest import GeneratorManifestReader


async def test_generator_manifest_is_read_without_field_assumptions(tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"run_id": "run-1", "custom": 1}), encoding="utf-8")
    payload = await GeneratorManifestReader().read(path)
    assert payload == {"run_id": "run-1", "custom": 1}
