#!/usr/bin/env python3
"""Run one real Gate-to-Evidence-to-SemanticContext smoke test."""

from __future__ import annotations

import argparse
import asyncio
import json
import uuid

from crt_agent.catalog.semantic_repository import SemanticRepository
from crt_agent.config import get_settings
from crt_agent.evidence.factory import build_evidence_runtime
from crt_agent.evidence.models import CollectionStatus, EvidenceType
from crt_agent.evidence.store import SeaweedEvidenceStore
from crt_agent.facts.semantic import build_semantic_context
from crt_agent.persistence import build_object_store


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gate-run-id", required=True)
    parser.add_argument("--pipeline-run-id", required=True)
    parser.add_argument("--dt", required=True, dest="target_dt")
    parser.add_argument("--generator-manifest-path")
    parser.add_argument("--case-id")
    parser.add_argument("--collection-id")
    return parser.parse_args()


async def run(args: argparse.Namespace) -> int:
    case_id = args.case_id or f"smoke-case-{uuid.uuid4().hex[:12]}"
    collection_id = args.collection_id or f"smoke-collection-{uuid.uuid4().hex[:12]}"
    settings = get_settings()
    runtime = await build_evidence_runtime(settings)
    try:
        request = runtime.build_request(
            case_id=case_id,
            collection_id=collection_id,
            pipeline_run_id=args.pipeline_run_id,
            target_dt=args.target_dt,
            gate_run_id=args.gate_run_id,
            generator_manifest_path=args.generator_manifest_path,
        )
        bundle = await runtime.collector.collect_full(request)
        with runtime.database.session() as session:
            semantic = build_semantic_context(
                bundle,
                SemanticRepository(session),
            )
        store = SeaweedEvidenceStore(build_object_store(settings))
        loaded = await store.load(bundle.bundle_id)

        summary = {
            "bundle_id": bundle.bundle_id,
            "status": bundle.status.value,
            "items": len(bundle.items),
            "counts": {
                evidence_type.value: len(bundle.items_of_type(evidence_type))
                for evidence_type in EvidenceType
            },
            "coverage": {row.source_name: row.status.value for row in bundle.coverage},
            "gate_specs": len(semantic.context.gate_specs),
            "metrics": len(semantic.context.metrics),
            "semantic_complete": semantic.complete,
            "restored_bundle_matches": loaded.bundle_id == bundle.bundle_id,
        }
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return (
            0
            if bundle.status == CollectionStatus.COMPLETE
            and semantic.complete
            and loaded.bundle_id == bundle.bundle_id
            else 1
        )
    finally:
        await runtime.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run(parse_args())))
