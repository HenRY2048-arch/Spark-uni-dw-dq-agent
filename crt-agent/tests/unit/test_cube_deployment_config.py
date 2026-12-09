from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]
CUBE_MODEL_DIR = ROOT / "infra" / "cube" / "model" / "cubes"
COMPOSE_PATH = ROOT / "infra" / "docker-compose.yml"


def test_cube_models_define_expected_probe_surface_and_access_group() -> None:
    cubes: dict[str, dict[str, object]] = {}
    for path in sorted(CUBE_MODEL_DIR.glob("*.yml")):
        payload = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert isinstance(payload, dict)
        for cube in payload["cubes"]:
            name = cube["name"]
            assert name not in cubes
            cubes[name] = cube

    assert {
        "ods_events",
        "dwd_consume",
        "consume_pairing_orphans",
        "verify_heat",
        "verify_attribution",
    }.issubset(cubes)
    for cube in cubes.values():
        policies = cube["access_policy"]
        assert any(policy["group"] == "crt_agent_probe" for policy in policies)


def test_cube_compose_is_pinned_and_uses_duckdb_seaweedfs_endpoint() -> None:
    compose = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    cube = compose["services"]["cube"]
    env = cube["environment"]

    assert cube["image"] == "crt-cube:1.8.34"
    assert cube["build"]["context"] == "./cube"
    assert cube["profiles"] == ["cube", "tools"]
    assert env["CUBEJS_DEV_MODE"] == "false"
    assert env["CUBEJS_DB_TYPE"] == "duckdb"
    assert env["CUBEJS_DB_DUCKDB_EXTENSIONS"] == "delta,httpfs"
    assert env["CUBEJS_DB_DUCKDB_S3_ENDPOINT"] == "http://seaweedfs:8333"
    assert env["CUBEJS_DB_DUCKDB_S3_URL_STYLE"] == "path"
