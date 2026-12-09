from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

import crt_agent.persistence.agent_models  # noqa: F401
from crt_agent.catalog.models import GateSemanticInstanceRecord
from crt_agent.catalog.semantic_catalog import CRT_GATE_V2_SEMANTIC_CATALOG
from crt_agent.catalog.semantic_export import (
    export_semantic_catalog,
    render_semantic_catalog_markdown,
)
from crt_agent.catalog.semantic_import import (
    import_semantic_catalog,
    load_planned_lineage,
)
from crt_agent.catalog.semantic_repository import SemanticRepository
from crt_agent.persistence.database import Base


def test_semantic_import_is_idempotent_and_resolvable_by_exact_version():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    lineage = load_planned_lineage("../lineage/crt_plan_lineage.json")

    with Session(engine, expire_on_commit=False) as session:
        first = import_semantic_catalog(
            session,
            CRT_GATE_V2_SEMANTIC_CATALOG,
            lineage,
        )
        session.commit()
        second = import_semantic_catalog(
            session,
            CRT_GATE_V2_SEMANTIC_CATALOG,
            lineage,
        )
        session.commit()

        assert first == second
        assert session.query(GateSemanticInstanceRecord).count() == 9
        semantics = SemanticRepository(session).list_active_gate_semantics()
        assert {item.gate_id for item in semantics} == {
            gate.gate_id for gate in CRT_GATE_V2_SEMANTIC_CATALOG.gates
        }
        gate = SemanticRepository(session).get_gate_semantic("IV-1-03", "gate-v2")
        assert gate is not None
        assert gate.slots["join_keys"] == ["user_id", "session_id", "item_id"]
        export = export_semantic_catalog(session)
        markdown = render_semantic_catalog_markdown(export)
        assert "确认目标日每条 leave_item" in markdown
        assert "`failure_measure`" in markdown
