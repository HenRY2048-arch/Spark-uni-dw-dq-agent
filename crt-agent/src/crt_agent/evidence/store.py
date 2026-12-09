"""证据账本的持久化接口。

Collector 不直接依赖 SeaweedFS。生产环境使用 `SeaweedEvidenceStore`，测试或
其他环境可以继承 `EvidenceStore` 替换存储方式。
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod

from crt_agent.persistence import ObjectStore

from .models import EvidenceBundle, EvidenceItem

_BUNDLE_ID = re.compile(r"^bundle-[a-f0-9]{24}$")


class EvidenceStore(ABC):
    """保存不可变 EvidenceItem 和 Bundle 快照。"""

    @abstractmethod
    async def save(self, bundle: EvidenceBundle) -> EvidenceBundle:
        """保存 Bundle，返回带 artifact_refs 的新 Bundle。"""

    @abstractmethod
    async def load(self, bundle_id: str) -> EvidenceBundle:
        """按 Bundle ID 加载不可变快照。"""

    @abstractmethod
    async def exists(self, bundle_id: str) -> bool:
        """判断 Bundle 快照是否存在。"""


class SeaweedEvidenceStore(EvidenceStore):
    """把每条证据和 Bundle 清单写入现有 SeaweedFS。"""

    def __init__(self, object_store: ObjectStore) -> None:
        self._object_store = object_store

    async def save(self, bundle: EvidenceBundle) -> EvidenceBundle:
        item_refs = await self._save_items(bundle)
        manifest_key = (
            f"runs/{bundle.case_id}/collections/{bundle.collection_id}"
            f"/manifests/{bundle.bundle_id}.json"
        )
        bundle_key = self._bundle_key(bundle.bundle_id)
        refs = {
            **item_refs,
            "manifest": manifest_key,
            "bundle": bundle_key,
        }
        stored_bundle = bundle.model_copy(update={"artifact_refs": refs})
        await self._object_store.put_json(
            manifest_key,
            stored_bundle.model_dump(mode="json"),
        )
        await self._object_store.put_json(
            bundle_key,
            stored_bundle.model_dump(mode="json"),
        )
        return stored_bundle

    async def load(self, bundle_id: str) -> EvidenceBundle:
        """Load the canonical Bundle snapshot by its globally unique ID."""

        self._validate_bundle_id(bundle_id)
        payload = await self._object_store.get_json(self._bundle_key(bundle_id))
        bundle = EvidenceBundle.model_validate(payload)
        if bundle.bundle_id != bundle_id:
            raise ValueError(
                f"Bundle 内容 ID 不匹配：requested={bundle_id!r}, stored={bundle.bundle_id!r}"
            )
        return bundle

    async def exists(self, bundle_id: str) -> bool:
        self._validate_bundle_id(bundle_id)
        return await self._object_store.exists(self._bundle_key(bundle_id))

    async def _save_items(self, bundle: EvidenceBundle) -> dict[str, str]:
        refs: dict[str, str] = {}
        for item in bundle.items:
            key = self._item_key(bundle, item)
            await self._object_store.put_json(
                key,
                item.model_dump(mode="json"),
            )
            refs[item.evidence_id] = key
        return refs

    @staticmethod
    def _item_key(bundle: EvidenceBundle, item: EvidenceItem) -> str:
        return (
            f"runs/{bundle.case_id}/collections/{bundle.collection_id}"
            f"/evidence/{item.evidence_type.value}/{item.evidence_id}.json"
        )

    @staticmethod
    def _bundle_key(bundle_id: str) -> str:
        return f"runs/bundles/{bundle_id}.json"

    @staticmethod
    def _validate_bundle_id(bundle_id: str) -> None:
        if not _BUNDLE_ID.fullmatch(bundle_id):
            raise ValueError(f"Invalid evidence bundle id: {bundle_id!r}")
