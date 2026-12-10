from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from typing import Any

import crt_agent.persistence.agent_models  # noqa: F401
import crt_agent.workflow.nodes as nodes_module
from crt_agent.analysis import CubeProbeMatchResult
from crt_agent.contracts.models import (
    AgentCase,
    FactSheet,
    SkillSelection,
    SufficiencyResult,
)
from crt_agent.evidence.models import (
    CollectionStatus,
    EvidenceBundle,
    EvidenceCollectionRequest,
    EvidenceType,
)
from crt_agent.persistence import Database
from crt_agent.persistence.agent_repository import AgentCaseRepository, AgentRunRepository
from crt_agent.persistence.database import Base
from crt_agent.providers.probe import (
    CubeProbeCapability,
    CubeQuery,
    CubeQueryResult,
)
from crt_agent.workflow import AgentNodes, CrtAgentState
from crt_agent.workflow.state import (
    EvidenceState,
    FactsState,
    SkillsState,
    SufficiencyState,
)


async def test_cube_probe_sample_approval_and_final_result_merge(monkeypatch: Any) -> None:
    database = _database()
    case = _case()
    _create_run(database, case)
    store = _MemoryEvidenceStore(_bundle(case.case_id))
    collector = _FakeCollector(store)
    runtime = SimpleNamespace(
        settings=SimpleNamespace(),
        database=database,
        collector=collector,
        build_request=lambda **kwargs: EvidenceCollectionRequest(
            case_id=kwargs["case_id"],
            collection_id=kwargs["collection_id"],
            pipeline_run_id=kwargs["pipeline_run_id"],
            target_dt=kwargs["target_dt"],
            gate_run_id=kwargs["gate_run_id"],
            required_evidence_types=(
                EvidenceType.GATE,
                EvidenceType.RUNTIME,
                EvidenceType.LINEAGE,
                EvidenceType.SEMANTIC,
                EvidenceType.PROBE,
            ),
        ),
    )
    capability = CubeProbeCapability(
        capability_id="cube.consume_pairing_orphans",
        description="orphan sample",
        cube_names=("consume_pairing_orphans",),
        max_sample_rows=5,
        max_final_rows=20,
    )
    nodes = AgentNodes(
        evidence_runtime=runtime,  # type: ignore[arg-type]
        evidence_store=store,
        database=database,
        skill_registry=SimpleNamespace(list=lambda: []),  # type: ignore[arg-type]
        claim_generator=None,
        object_store=_MemoryObjectStore(),  # type: ignore[arg-type]
        cube_client=_FakeCubeClient(),  # type: ignore[arg-type]
        cube_capabilities=(capability,),
        cube_query_generator=_FakeGenerator(),  # type: ignore[arg-type]
        cube_sample_matcher=_FakeMatcher("high", True),  # type: ignore[arg-type]
    )
    state = CrtAgentState.initial(run_id="run-1", case=case)
    state.evidence = EvidenceState(
        collection_id="collection-1",
        current_bundle_id=store.current.bundle_id,
        bundle_revision=1,
        bundle_status=CollectionStatus.COMPLETE,
    )
    state.facts = FactsState(sheet=FactSheet(), revision=1)
    state.skills = SkillsState(
        selection=SkillSelection(selected_skill_ids=("diagnose-consume-pairing",))
    )
    state.sufficiency = SufficiencyState(
        result=SufficiencyResult(
            route="needs_probe",
            candidate_probe_ids=(capability.capability_id,),
        )
    )
    monkeypatch.setattr(
        nodes_module,
        "interrupt",
        lambda payload: {"action": "approve", "reason": "approved"},
    )

    result = await nodes._run_cube_probe(state, (capability.capability_id,))

    assert result.probes.status == "completed"
    assert result.probes.cube is not None
    assert result.probes.cube.approval_status == "approved"
    assert result.probes.cube.sample_match == "high"
    assert result.probes.cube.final_raw_ref
    assert len(collector.appended) == 2
    semantic_match = next(
        item
        for item in store.current.items_of_type(EvidenceType.PROBE)
        if item.subtype == "cube_query_semantic_match"
    )
    assert semantic_match.payload["capability_id"] == capability.capability_id
    assert any(
        item.subtype == "cube_query_result"
        for item in store.current.items_of_type(EvidenceType.PROBE)
    )


class _FakeGenerator:
    async def generate(self, **kwargs: object) -> CubeQuery:
        return CubeQuery(
            dimensions=[
                "consume_pairing_orphans.leave_event_id",
                "consume_pairing_orphans.session_id",
            ],
            filters=[
                {
                    "member": "consume_pairing_orphans.dt",
                    "operator": "equals",
                    "values": ["2026-11-20"],
                }
            ],
            limit=5,
        )


class _FakeCubeClient:
    async def meta(self) -> dict[str, object]:
        return {"cubes": []}

    async def load(
        self,
        query: CubeQuery,
        *,
        object_store: object,
        raw_ref: str,
    ) -> CubeQueryResult:
        return CubeQueryResult(
            rows=[
                {
                    "consume_pairing_orphans.leave_event_id": "leave-1",
                    "consume_pairing_orphans.session_id": "session-1",
                }
            ],
            query=query,
            raw_ref=raw_ref,
        )


class _FakeMatcher:
    def __init__(self, level: str, safe: bool) -> None:
        self.level = level
        self.safe = safe

    async def assess(self, **kwargs: object) -> CubeProbeMatchResult:
        return CubeProbeMatchResult(
            match_level=self.level,
            matched_aspects=("session/item/time fields",),
            mismatched_aspects=(),
            missing_fields=(),
            semantic_rationale="样本可以支持 orphan 键分布检查",
            safe_to_request_approval=self.safe,
        )


class _MemoryObjectStore:
    async def put_json(self, key: str, payload: object) -> str:
        return key


class _MemoryEvidenceStore:
    def __init__(self, bundle: EvidenceBundle) -> None:
        self.current = bundle
        self._counter = 1

    async def save(self, bundle: EvidenceBundle) -> EvidenceBundle:
        self.current = bundle
        return bundle

    async def load(self, bundle_id: str) -> EvidenceBundle:
        return self.current

    async def exists(self, bundle_id: str) -> bool:
        return True

    def next_id(self) -> str:
        self._counter += 1
        return f"bundle-{self._counter:024x}"


class _FakeCollector:
    def __init__(self, store: _MemoryEvidenceStore) -> None:
        self._store = store
        self.appended: list[tuple[object, ...]] = []

    async def append_items(
        self,
        request: EvidenceCollectionRequest,
        previous_bundle: EvidenceBundle,
        *,
        source_name: str,
        evidence_type: EvidenceType,
        items: object,
        issues: object = (),
    ) -> EvidenceBundle:
        materialized = tuple(items)  # type: ignore[arg-type]
        self.appended.append(materialized)
        bundle = previous_bundle.model_copy(
            update={
                "bundle_id": self._store.next_id(),
                "items": (*previous_bundle.items, *materialized),
            }
        )
        return await self._store.save(bundle)


def _database() -> Database:
    database = Database("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(database.engine)
    return database


def _create_run(database: Database, case: AgentCase) -> None:
    with database.session() as session:
        AgentCaseRepository(session).create(case)
        AgentRunRepository(session).create(run_id="run-1", case_id=case.case_id)


def _case() -> AgentCase:
    return AgentCase(
        case_id="case-1",
        trigger_type="gate_run",
        target_dt=date(2026, 11, 20),
        gate_run_id="gate-1",
    )


def _bundle(case_id: str) -> EvidenceBundle:
    return EvidenceBundle(
        bundle_id="bundle-000000000000000000000001",
        case_id=case_id,
        collection_id="collection-1",
        status=CollectionStatus.COMPLETE,
        items=(),
        coverage=(),
        issues=(),
    )
