"""Canonical Dataset catalog and Spark binding resolution."""

from __future__ import annotations

from dataclasses import dataclass

from .contracts import DatasetSpec
from .spark import SparkDatasetResolver


@dataclass(frozen=True)
class ResolvedDataset:
    """A canonical Dataset plus its developer-owned physical binding."""

    dataset_id: str
    spec: DatasetSpec


class DatasetCatalog:
    """Resolve canonical IDs and aliases without leaking physical names upstream."""

    def __init__(self, datasets: tuple[DatasetSpec, ...]) -> None:
        self._by_id = {dataset.dataset_id: dataset for dataset in datasets}
        self._aliases: dict[str, str] = {}
        for dataset in datasets:
            for name in (dataset.dataset_id, *dataset.aliases):
                self._aliases[name] = dataset.dataset_id

    @property
    def dataset_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._by_id))

    def resolve(self, identity: str) -> ResolvedDataset:
        dataset_id = self._aliases.get(identity)
        if dataset_id is None:
            raise KeyError(f"Unknown Dataset: {identity}")
        return ResolvedDataset(dataset_id=dataset_id, spec=self._by_id[dataset_id])

    def get(self, dataset_id: str) -> DatasetSpec:
        try:
            return self._by_id[dataset_id]
        except KeyError as exc:
            raise KeyError(f"Unknown Dataset: {dataset_id}") from exc


class SparkDatasetCatalog:
    """Resolve and read canonical Datasets through the configured Spark binding."""

    def __init__(
        self,
        catalog: DatasetCatalog,
        resolver: SparkDatasetResolver,
    ) -> None:
        self._catalog = catalog
        self._resolver = resolver

    @property
    def dataset_ids(self) -> tuple[str, ...]:
        return self._catalog.dataset_ids

    def dataframe(self, identity: str) -> object:
        return self._resolver.read(self._catalog.resolve(identity).spec)
