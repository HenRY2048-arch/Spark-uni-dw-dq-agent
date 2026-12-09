from __future__ import annotations

import pytest

from crt_agent.evidence.models import EvidenceBundle
from crt_agent.evidence.store import SeaweedEvidenceStore


class FakeObjectStore:
    def __init__(self) -> None:
        self.objects: dict[str, object] = {}

    async def put_json(self, key: str, payload: object) -> str:
        self.objects[key] = payload
        return key

    async def get_json(self, key: str) -> object:
        return self.objects[key]

    async def exists(self, key: str) -> bool:
        return key in self.objects


async def test_bundle_can_be_loaded_by_global_bundle_id():
    store = FakeObjectStore()
    evidence_store = SeaweedEvidenceStore(store)  # type: ignore[arg-type]
    bundle = EvidenceBundle(
        bundle_id="bundle-0123456789abcdef01234567",
        case_id="case-1",
        collection_id="collection-1",
        status="empty",
        items=(),
        coverage=(),
        issues=(),
    )

    saved = await evidence_store.save(bundle)
    assert await evidence_store.exists(bundle.bundle_id)
    loaded = await evidence_store.load(bundle.bundle_id)

    assert loaded.bundle_id == bundle.bundle_id
    assert saved.artifact_refs["bundle"] == ("runs/bundles/bundle-0123456789abcdef01234567.json")


async def test_invalid_bundle_id_is_rejected_before_storage_access():
    evidence_store = SeaweedEvidenceStore(FakeObjectStore())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Invalid evidence bundle id"):
        await evidence_store.load("../../secret")
