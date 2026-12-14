"""SQLite and FTS5 storage for compact historical diagnostic cases."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from crt_agent.contracts.models import AgentRunReport, Fact
from crt_agent.evidence.models import EvidenceBundle, EvidenceType

from .models import (
    HistoryCaseCard,
    HistoryCaseSummary,
    HistoryResolutionStatus,
    HistorySearchContext,
    HistorySearchQuery,
    HistorySearchUsage,
)

_SEARCHABLE_STATUSES = ("reviewed", "root_cause_confirmed", "fix_verified")


@dataclass(frozen=True)
class HistoryProjection:
    """Structured projection built from one completed Agent run."""

    history_case_id: str
    source_case_id: str
    source_run_id: str
    report_id: str
    bundle_id: str
    report_json_ref: str | None
    target_dt: str
    gate_run_id: str
    pipeline_run_id: str | None
    contract_hash: str | None
    report_type: str
    report_authority: str
    gate_signature: tuple[dict[str, Any], ...]
    fact_signature: dict[str, Any]
    evidence_profile: dict[str, Any]
    probe_profile: dict[str, Any]
    hypotheses: tuple[str, ...]
    checks: tuple[str, ...]
    missing_evidence: tuple[str, ...]
    search_text: str
    created_at: str


class HistoryMemoryStore:
    """Store candidate cases and retrieve only human-reviewed compatible cases."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def project_report(
        self,
        report: AgentRunReport,
        bundle: EvidenceBundle,
        *,
        report_json_ref: str | None = None,
        source_run_id: str | None = None,
    ) -> HistoryCaseSummary:
        """Create or refresh a candidate from immutable run artifacts."""

        projection = _project_report(
            report,
            bundle,
            report_json_ref=report_json_ref,
            source_run_id=source_run_id,
        )
        with closing(self._connect()) as connection:
            existing = connection.execute(
                "SELECT resolution_status, reviewer, review_summary, root_cause, "
                "hypothesis_decisions, useful_checks, eliminated_hypotheses, human_confirmed, "
                "usable_for_root_cause, usable_for_check_ordering, reviewed_at "
                "FROM history_case WHERE history_case_id = ?",
                (projection.history_case_id,),
            ).fetchone()
            now = _now()
            search_text = projection.search_text
            if existing is None:
                connection.execute(
                    """
                    INSERT INTO history_case (
                        history_case_id, source_case_id, source_run_id, report_id,
                        bundle_id, report_json_ref, target_dt, gate_run_id,
                        pipeline_run_id, contract_hash, report_type, report_authority,
                        gate_signature, fact_signature, evidence_profile, probe_profile,
                        hypotheses, useful_checks, eliminated_hypotheses,
                        missing_evidence, search_text, resolution_status, reviewer,
                        review_summary, root_cause, hypothesis_decisions,
                        human_confirmed, usable_for_root_cause,
                        usable_for_check_ordering, reviewed_at, invalidated_at,
                        invalidated_reason, created_at, updated_at
                    ) VALUES (
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                        ?, ?, 'candidate', NULL, NULL, NULL, '[]', 0, 0, 0, NULL,
                        NULL, NULL, ?, ?
                    )
                    """,
                    (
                        projection.history_case_id,
                        projection.source_case_id,
                        projection.source_run_id,
                        projection.report_id,
                        projection.bundle_id,
                        projection.report_json_ref,
                        projection.target_dt,
                        projection.gate_run_id,
                        projection.pipeline_run_id,
                        projection.contract_hash,
                        projection.report_type,
                        projection.report_authority,
                        _json(projection.gate_signature),
                        _json(projection.fact_signature),
                        _json(projection.evidence_profile),
                        _json(projection.probe_profile),
                        _json(projection.hypotheses),
                        _json(projection.checks),
                        _json(()),
                        _json(projection.missing_evidence),
                        projection.search_text,
                        projection.created_at,
                        now,
                    ),
                )
            else:
                search_text = _merge_search_text(projection.search_text, existing)
                connection.execute(
                    """
                    UPDATE history_case SET
                        report_id = ?, bundle_id = ?, report_json_ref = ?,
                        target_dt = ?, gate_run_id = ?, pipeline_run_id = ?,
                        contract_hash = ?, report_type = ?, report_authority = ?,
                        gate_signature = ?, fact_signature = ?, evidence_profile = ?,
                        probe_profile = ?, hypotheses = ?, missing_evidence = ?,
                        search_text = ?, updated_at = ?
                    WHERE history_case_id = ?
                    """,
                    (
                        projection.report_id,
                        projection.bundle_id,
                        projection.report_json_ref,
                        projection.target_dt,
                        projection.gate_run_id,
                        projection.pipeline_run_id,
                        projection.contract_hash,
                        projection.report_type,
                        projection.report_authority,
                        _json(projection.gate_signature),
                        _json(projection.fact_signature),
                        _json(projection.evidence_profile),
                        _json(projection.probe_profile),
                        _json(projection.hypotheses),
                        _json(projection.missing_evidence),
                        search_text,
                        now,
                        projection.history_case_id,
                    ),
                )

            self._replace_indexes(
                connection,
                projection,
                search_text=search_text,
            )
            connection.commit()
            return self._summary(connection, projection.history_case_id)

    def review(
        self,
        history_case_id: str,
        *,
        status: HistoryResolutionStatus,
        reviewer: str,
        summary: str = "",
        root_cause: str | None = None,
        useful_checks: tuple[str, ...] = (),
        eliminated_hypotheses: tuple[str, ...] = (),
    ) -> HistoryCaseSummary:
        """Apply a human review decision and make the case retrievable if eligible."""

        if status not in {
            "reviewed",
            "root_cause_confirmed",
            "fix_verified",
            "rejected",
            "superseded",
        }:
            raise ValueError(f"Unsupported review status: {status}")
        if not reviewer.strip():
            raise ValueError("reviewer must not be empty")
        if status in {"root_cause_confirmed", "fix_verified"} and not (root_cause or "").strip():
            raise ValueError("root_cause is required for confirmed cases")

        reviewed_at = _now()
        usable_for_root_cause = status in {"root_cause_confirmed", "fix_verified"}
        usable_for_check_ordering = status in _SEARCHABLE_STATUSES
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT search_text, useful_checks, eliminated_hypotheses "
                "FROM history_case WHERE history_case_id = ?",
                (history_case_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Unknown history case: {history_case_id}")

            merged_checks = tuple(dict.fromkeys((*_loads(row["useful_checks"]), *useful_checks)))
            merged_eliminated = tuple(
                dict.fromkeys((*_loads(row["eliminated_hypotheses"]), *eliminated_hypotheses))
            )
            merged_text = " ".join(
                part
                for part in (
                    row["search_text"],
                    summary,
                    root_cause or "",
                    *merged_checks,
                    *merged_eliminated,
                )
                if part
            )
            connection.execute(
                """
                UPDATE history_case SET
                    resolution_status = ?, reviewer = ?, review_summary = ?,
                    root_cause = ?, useful_checks = ?, eliminated_hypotheses = ?,
                    human_confirmed = ?, usable_for_root_cause = ?,
                    usable_for_check_ordering = ?, reviewed_at = ?,
                    invalidated_at = CASE WHEN ? IN ('superseded', 'rejected')
                                          THEN ? ELSE NULL END,
                    invalidated_reason = CASE WHEN ? IN ('superseded', 'rejected')
                                              THEN ? ELSE NULL END,
                    search_text = ?, updated_at = ?
                WHERE history_case_id = ?
                """,
                (
                    status,
                    reviewer,
                    summary,
                    root_cause,
                    _json(merged_checks),
                    _json(merged_eliminated),
                    int(status != "superseded"),
                    int(usable_for_root_cause),
                    int(usable_for_check_ordering),
                    reviewed_at,
                    status,
                    reviewed_at,
                    status,
                    summary or root_cause or status,
                    merged_text,
                    reviewed_at,
                    history_case_id,
                ),
            )
            connection.execute(
                "DELETE FROM history_case_fts WHERE history_case_id = ?",
                (history_case_id,),
            )
            connection.execute(
                "INSERT INTO history_case_fts (history_case_id, search_text) VALUES (?, ?)",
                (history_case_id, merged_text),
            )
            connection.commit()
            return self._summary(connection, history_case_id)

    def search(
        self,
        query: HistorySearchQuery,
        *,
        context: HistorySearchContext,
        using_run_id: str | None = None,
    ) -> tuple[HistoryCaseCard, ...]:
        """Retrieve compatible reviewed cases; returned cards are never Evidence."""

        current_pairs = {
            (gate_id, version)
            for gate_id, version in context.gate_versions.items()
            if gate_id and version
        }
        requested_gates = set(query.gate_ids)
        pairs = {
            pair for pair in current_pairs if not requested_gates or pair[0] in requested_gates
        }
        if current_pairs and not pairs:
            return ()

        clauses = [
            f"h.resolution_status IN ({','.join('?' for _ in _SEARCHABLE_STATUSES)})",
            "h.invalidated_at IS NULL",
            "h.usable_for_check_ordering = 1",
        ]
        parameters: list[Any] = [*_SEARCHABLE_STATUSES]
        if context.contract_hash:
            clauses.append("(h.contract_hash IS NULL OR h.contract_hash = ?)")
            parameters.append(context.contract_hash)
        if pairs:
            pair_clauses = []
            for gate_id, version in sorted(pairs):
                pair_clauses.append("(hg.gate_id = ? AND hg.gate_version = ?)")
                parameters.extend((gate_id, version))
            clauses.append(
                "EXISTS (SELECT 1 FROM history_case_gate hg "
                "WHERE hg.history_case_id = h.history_case_id AND ("
                + " OR ".join(pair_clauses)
                + "))"
            )
        elif requested_gates and not current_pairs:
            gate_values = tuple(sorted(requested_gates))
            clauses.append(
                "EXISTS (SELECT 1 FROM history_case_gate hg "
                "WHERE hg.history_case_id = h.history_case_id AND hg.gate_id IN ("
                + ",".join("?" for _ in gate_values)
                + "))"
            )
            parameters.extend(gate_values)

        fact_types = tuple(dict.fromkeys(query.fact_types or context.fact_types))
        if fact_types:
            clauses.append(
                "EXISTS (SELECT 1 FROM history_case_fact_type hf "
                "WHERE hf.history_case_id = h.history_case_id AND hf.fact_type IN ("
                + ",".join("?" for _ in fact_types)
                + "))"
            )
            parameters.extend(fact_types)

        search_text = query.query.strip()
        if len(search_text) >= 3:
            sql = (
                "SELECT h.*, bm25(history_case_fts) AS rank "
                "FROM history_case h JOIN history_case_fts "
                "ON history_case_fts.history_case_id = h.history_case_id "
                "WHERE "
                + " AND ".join((*clauses, "history_case_fts MATCH ?"))
                + " ORDER BY rank ASC, h.reviewed_at DESC LIMIT ?"
            )
            parameters.extend((_fts_phrase(search_text), query.max_cases))
        else:
            if search_text:
                clauses.append(
                    "(h.search_text LIKE ? OR h.root_cause LIKE ? OR h.source_case_id LIKE ?)"
                )
                pattern = f"%{search_text}%"
                parameters.extend((pattern, pattern, pattern))
            sql = (
                "SELECT h.*, 0.0 AS rank FROM history_case h WHERE "
                + " AND ".join(clauses)
                + " ORDER BY h.reviewed_at DESC LIMIT ?"
            )
            parameters.append(query.max_cases)

        with closing(self._connect()) as connection:
            rows = connection.execute(sql, parameters).fetchall()
            cards = tuple(self._card(connection, row, context) for row in rows)
            if using_run_id is not None:
                searched_at = _now()
                connection.execute(
                    "INSERT INTO history_memory_query "
                    "(using_run_id, query, gate_ids, fact_types, returned_case_ids, "
                    "returned_count, searched_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        using_run_id,
                        search_text,
                        _json(query.gate_ids),
                        _json(query.fact_types),
                        _json([card.history_case_id for card in cards]),
                        len(cards),
                        searched_at,
                    ),
                )
                for card in cards:
                    connection.execute(
                        "INSERT INTO history_memory_usage "
                        "(history_case_id, using_run_id, query, returned_at) VALUES (?, ?, ?, ?)",
                        (card.history_case_id, using_run_id, search_text, _now()),
                    )
                connection.commit()
            return cards

    def list_cases(self, *, limit: int = 50) -> tuple[HistoryCaseSummary, ...]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                "SELECT history_case_id FROM history_case ORDER BY created_at DESC LIMIT ?",
                (max(1, limit),),
            ).fetchall()
            return tuple(self._summary(connection, row["history_case_id"]) for row in rows)

    def get(self, history_case_id: str) -> HistoryCaseSummary:
        with closing(self._connect()) as connection:
            return self._summary(connection, history_case_id)

    def list_usage(self, run_id: str) -> tuple[HistorySearchUsage, ...]:
        """Return every audited history-tool call made by one Agent run."""

        with closing(self._connect()) as connection:
            rows = connection.execute(
                "SELECT * FROM history_memory_query WHERE using_run_id = ? "
                "ORDER BY searched_at ASC, usage_id ASC",
                (run_id,),
            ).fetchall()
            return tuple(
                HistorySearchUsage(
                    usage_id=int(row["usage_id"]),
                    using_run_id=row["using_run_id"],
                    query=row["query"],
                    gate_ids=tuple(_loads(row["gate_ids"])),
                    fact_types=tuple(_loads(row["fact_types"])),
                    returned_case_ids=tuple(_loads(row["returned_case_ids"])),
                    returned_count=int(row["returned_count"]),
                    searched_at=row["searched_at"],
                )
                for row in rows
            )

    def _initialize(self) -> None:
        with closing(self._connect()) as connection:
            connection.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS history_case (
                    history_case_id TEXT PRIMARY KEY,
                    source_case_id TEXT NOT NULL,
                    source_run_id TEXT NOT NULL UNIQUE,
                    report_id TEXT NOT NULL UNIQUE,
                    bundle_id TEXT NOT NULL,
                    report_json_ref TEXT,
                    target_dt TEXT NOT NULL,
                    gate_run_id TEXT NOT NULL,
                    pipeline_run_id TEXT,
                    contract_hash TEXT,
                    report_type TEXT NOT NULL,
                    report_authority TEXT NOT NULL,
                    gate_signature TEXT NOT NULL,
                    fact_signature TEXT NOT NULL,
                    evidence_profile TEXT NOT NULL,
                    probe_profile TEXT NOT NULL,
                    hypotheses TEXT NOT NULL,
                    useful_checks TEXT NOT NULL,
                    eliminated_hypotheses TEXT NOT NULL,
                    missing_evidence TEXT NOT NULL,
                    search_text TEXT NOT NULL,
                    resolution_status TEXT NOT NULL,
                    reviewer TEXT,
                    review_summary TEXT,
                    root_cause TEXT,
                    hypothesis_decisions TEXT NOT NULL,
                    human_confirmed INTEGER NOT NULL DEFAULT 0,
                    usable_for_root_cause INTEGER NOT NULL DEFAULT 0,
                    usable_for_check_ordering INTEGER NOT NULL DEFAULT 0,
                    reviewed_at TEXT,
                    invalidated_at TEXT,
                    invalidated_reason TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS history_case_gate (
                    history_case_id TEXT NOT NULL,
                    gate_id TEXT NOT NULL,
                    gate_version TEXT NOT NULL,
                    status TEXT NOT NULL,
                    action TEXT,
                    primary_dataset_id TEXT,
                    PRIMARY KEY (history_case_id, gate_id, gate_version)
                );
                CREATE INDEX IF NOT EXISTS ix_history_case_gate_lookup
                    ON history_case_gate (gate_id, gate_version, status);
                CREATE TABLE IF NOT EXISTS history_case_fact_type (
                    history_case_id TEXT NOT NULL,
                    fact_type TEXT NOT NULL,
                    PRIMARY KEY (history_case_id, fact_type)
                );
                CREATE VIRTUAL TABLE IF NOT EXISTS history_case_fts USING fts5(
                    history_case_id UNINDEXED,
                    search_text,
                    tokenize='trigram'
                );
                CREATE TABLE IF NOT EXISTS history_memory_usage (
                    usage_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    history_case_id TEXT NOT NULL,
                    using_run_id TEXT NOT NULL,
                    query TEXT NOT NULL,
                    returned_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_history_usage_run
                    ON history_memory_usage (using_run_id, returned_at);
                CREATE TABLE IF NOT EXISTS history_memory_query (
                    usage_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    using_run_id TEXT NOT NULL,
                    query TEXT NOT NULL,
                    gate_ids TEXT NOT NULL,
                    fact_types TEXT NOT NULL,
                    returned_case_ids TEXT NOT NULL,
                    returned_count INTEGER NOT NULL,
                    searched_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_history_query_run
                    ON history_memory_query (using_run_id, searched_at);
                """
            )
            connection.commit()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=10)
        connection.row_factory = sqlite3.Row
        return connection

    def _replace_indexes(
        self,
        connection: sqlite3.Connection,
        projection: HistoryProjection,
        *,
        search_text: str,
    ) -> None:
        connection.execute(
            "DELETE FROM history_case_gate WHERE history_case_id = ?",
            (projection.history_case_id,),
        )
        connection.execute(
            "DELETE FROM history_case_fact_type WHERE history_case_id = ?",
            (projection.history_case_id,),
        )
        connection.execute(
            "DELETE FROM history_case_fts WHERE history_case_id = ?",
            (projection.history_case_id,),
        )
        for gate in projection.gate_signature:
            connection.execute(
                "INSERT OR REPLACE INTO history_case_gate "
                "(history_case_id, gate_id, gate_version, status, action, primary_dataset_id) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    projection.history_case_id,
                    gate["gate_id"],
                    gate["gate_version"],
                    gate["status"],
                    gate.get("action"),
                    gate.get("primary_dataset_id"),
                ),
            )
        for fact_type in projection.fact_signature.get("types", ()):
            connection.execute(
                "INSERT OR IGNORE INTO history_case_fact_type "
                "(history_case_id, fact_type) VALUES (?, ?)",
                (projection.history_case_id, fact_type),
            )
        connection.execute(
            "INSERT INTO history_case_fts (history_case_id, search_text) VALUES (?, ?)",
            (projection.history_case_id, search_text),
        )

    def _summary(
        self,
        connection: sqlite3.Connection,
        history_case_id: str,
    ) -> HistoryCaseSummary:
        row = connection.execute(
            "SELECT * FROM history_case WHERE history_case_id = ?",
            (history_case_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"Unknown history case: {history_case_id}")
        return HistoryCaseSummary(
            history_case_id=row["history_case_id"],
            source_case_id=row["source_case_id"],
            source_run_id=row["source_run_id"],
            target_dt=row["target_dt"],
            gate_run_id=row["gate_run_id"],
            resolution_status=row["resolution_status"],
            root_cause=row["root_cause"],
            reviewer=row["reviewer"],
            reviewed_at=row["reviewed_at"],
            human_confirmed=bool(row["human_confirmed"]),
            usable_for_root_cause=bool(row["usable_for_root_cause"]),
            usable_for_check_ordering=bool(row["usable_for_check_ordering"]),
            invalidated_at=row["invalidated_at"],
        )

    def _card(
        self,
        connection: sqlite3.Connection,
        row: sqlite3.Row,
        context: HistorySearchContext,
    ) -> HistoryCaseCard:
        gates = {
            item["gate_id"]: item
            for item in _loads(row["gate_signature"])
            if isinstance(item, dict) and isinstance(item.get("gate_id"), str)
        }
        history_fact_types = set(_loads(row["fact_signature"]).get("types", ()))
        current_fact_types = set(context.fact_types)
        match_reasons: list[str] = []
        differences: list[str] = []
        for gate_id, version in sorted(context.gate_versions.items()):
            historical = gates.get(gate_id)
            if historical is None:
                continue
            if historical.get("gate_version") == version:
                match_reasons.append(
                    f"相同 Gate {gate_id}@{version}，历史状态={historical.get('status')}"
                )
            else:
                differences.append(
                    f"Gate {gate_id} 版本不同：当前 {version}，历史 "
                    f"{historical.get('gate_version')}"
                )
        shared_fact_types = sorted(history_fact_types & current_fact_types)
        if shared_fact_types:
            match_reasons.append("共同事实类型：" + ", ".join(shared_fact_types[:8]))
        if not differences:
            differences.append("仍需以当前 Case 的证据和 contract 为准")
        evidence_profile = _loads(row["evidence_profile"])
        lineage_quality = evidence_profile.get("lineage", {})

        return HistoryCaseCard(
            history_case_id=row["history_case_id"],
            source_case_id=row["source_case_id"],
            source_run_id=row["source_run_id"],
            target_dt=row["target_dt"],
            resolution_status=row["resolution_status"],
            root_cause=row["root_cause"],
            match_reasons=tuple(match_reasons),
            important_differences=tuple(differences),
            useful_checks=tuple(_loads(row["useful_checks"])),
            eliminated_hypotheses=tuple(_loads(row["eliminated_hypotheses"])),
            evidence_quality={
                "coverage": evidence_profile.get("coverage", {}),
                "lineage": lineage_quality if isinstance(lineage_quality, dict) else {},
            },
            usable_for_root_cause=bool(row["usable_for_root_cause"]),
            usable_for_check_ordering=bool(row["usable_for_check_ordering"]),
            reviewed_at=row["reviewed_at"],
        )


def _project_report(
    report: AgentRunReport,
    bundle: EvidenceBundle,
    *,
    report_json_ref: str | None,
    source_run_id: str | None,
) -> HistoryProjection:
    facts = (*report.fact_sheet.confirmed_facts, *report.fact_sheet.conflicts)
    gate_signature = tuple(_gate_rows(facts))
    fact_types = tuple(sorted({fact.fact_type for fact in facts}))
    evidence_profile = _evidence_profile(bundle)
    probe_profile = _probe_profile(facts)
    hypotheses = tuple(claim.statement for claim in report.analysis_claims)
    checks = tuple(item.statement for item in report.check_recommendations)

    searchable_facts = tuple(
        fact.statement for fact in facts if fact.fact_type != "lineage_observed_event"
    )
    search_text = "\n".join(
        dict.fromkeys(
            (
                *(
                    f"{gate['gate_id']}@{gate['gate_version']} "
                    f"{gate['status']} {gate.get('detail') or ''}"
                    for gate in gate_signature
                ),
                *searchable_facts,
                *hypotheses,
                *checks,
                *report.fact_sheet.missing_evidence,
            )
        )
    )
    digest = hashlib.sha256(
        f"{report.case.case_id}\x1f{report.case.gate_run_id}\x1f{report.report_id}".encode()
    ).hexdigest()[:16]
    return HistoryProjection(
        history_case_id=f"history-{digest}",
        source_case_id=report.case.case_id,
        source_run_id=source_run_id or _source_run_id(report, bundle),
        report_id=report.report_id,
        bundle_id=report.bundle_id,
        report_json_ref=report_json_ref,
        target_dt=report.case.target_dt.isoformat(),
        gate_run_id=report.case.gate_run_id,
        pipeline_run_id=report.case.pipeline_run_id,
        contract_hash=report.contract_hash or _bundle_gate_contract_hash(bundle),
        report_type=report.report_type,
        report_authority=report.authority,
        gate_signature=gate_signature,
        fact_signature={
            "types": list(fact_types),
            "missing_evidence_count": len(report.fact_sheet.missing_evidence),
        },
        evidence_profile=evidence_profile,
        probe_profile=probe_profile,
        hypotheses=hypotheses,
        checks=checks,
        missing_evidence=report.fact_sheet.missing_evidence,
        search_text=search_text,
        created_at=report.generated_at.isoformat(),
    )


def _gate_rows(facts: tuple[Fact, ...]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for fact in facts:
        if fact.fact_type != "gate_status":
            continue
        payload = fact.payload
        for gate_id in fact.gate_ids:
            version = payload.get("policy_version")
            status = payload.get("status")
            if not isinstance(version, str) or not version or not isinstance(status, str):
                continue
            rows.append(
                {
                    "gate_id": gate_id,
                    "gate_version": version,
                    "status": status,
                    "action": payload.get("action"),
                    "detail": payload.get("detail"),
                    "primary_dataset_id": next(iter(fact.dataset_ids), None),
                }
            )
    return rows


def _evidence_profile(bundle: EvidenceBundle) -> dict[str, Any]:
    coverage = {
        row.source_name: {
            "status": row.status.value,
            "item_count": row.item_count,
            "reason": row.reason,
        }
        for row in bundle.coverage
    }
    events: dict[str, list[dict[str, Any]]] = defaultdict(list)
    producer_statuses: dict[str, str] = {}
    for item in bundle.items_of_type(EvidenceType.LINEAGE):
        if item.subtype == "producer_status":
            component = item.payload.get("component")
            state = item.payload.get("state")
            if isinstance(component, str) and isinstance(state, str):
                producer_statuses[component] = state
        event = item.payload.get("openlineage_event")
        if isinstance(event, dict):
            run = event.get("run")
            if isinstance(run, dict) and isinstance(run.get("runId"), str):
                events[run["runId"]].append(event)
    event_types = Counter(
        event.get("eventType") for event_list in events.values() for event in event_list
    )
    complete_without_start = sum(
        any(event.get("eventType") == "COMPLETE" for event in event_list)
        and not any(event.get("eventType") == "START" for event in event_list)
        for event_list in events.values()
    )
    complete_with_dataset = sum(
        bool(event.get("inputs") or event.get("outputs"))
        for event_list in events.values()
        for event in event_list
        if event.get("eventType") == "COMPLETE"
    )
    return {
        "coverage": coverage,
        "lineage": {
            "event_count": sum(len(items) for items in events.values()),
            "start_count": event_types["START"],
            "complete_count": event_types["COMPLETE"],
            "complete_without_start_count": complete_without_start,
            "complete_with_dataset_count": complete_with_dataset,
            "producer_statuses": producer_statuses,
        },
    }


def _probe_profile(facts: tuple[Fact, ...]) -> dict[str, Any]:
    completed: list[dict[str, Any]] = []
    approvals: list[dict[str, Any]] = []
    for fact in facts:
        if fact.fact_type == "probe_result":
            completed.append(dict(fact.payload))
        elif fact.fact_type == "probe_approval":
            approvals.append(dict(fact.payload))
    return {"completed": completed, "approvals": approvals}


def _source_run_id(report: AgentRunReport, bundle: EvidenceBundle) -> str:
    for item in bundle.items:
        value = item.scope.run_ids.get("agent")
        if value:
            return value
    return report.report_id


def _bundle_gate_contract_hash(bundle: EvidenceBundle) -> str | None:
    hashes = {
        item.contract_hash for item in bundle.items_of_type(EvidenceType.GATE) if item.contract_hash
    }
    return next(iter(hashes)) if len(hashes) == 1 else None


def _merge_search_text(base: str, existing: sqlite3.Row | None) -> str:
    if existing is None:
        return base
    extras = " ".join(
        part
        for part in (
            existing["review_summary"],
            existing["root_cause"],
            *(_loads(existing["useful_checks"])),
            *(_loads(existing["hypothesis_decisions"])),
            *(_loads(existing["eliminated_hypotheses"])),
        )
        if isinstance(part, str) and part
    )
    return " ".join(dict.fromkeys((base, extras)))


def _fts_phrase(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _loads(value: str | None) -> Any:
    if not value:
        return []
    return json.loads(value)


def _now() -> str:
    return datetime.now(UTC).isoformat()
