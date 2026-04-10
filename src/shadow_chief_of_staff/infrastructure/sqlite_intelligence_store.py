from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Callable, TypeVar
from uuid import UUID

from shadow_chief_of_staff.core.intelligence import (
    CandidateDraft,
    CandidateKind,
    CandidateStatus,
    Complexity,
    CoordinationCandidate,
    FilterVerdict,
    NoiseReason,
    PipelineResult,
    RoutingDecision,
    TaskType,
    VerificationDetail,
    VerificationReason,
)

T = TypeVar("T")

SCHEMA = """
CREATE TABLE IF NOT EXISTS pipeline_results (
    workspace_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    pipeline_version TEXT NOT NULL,
    verdict TEXT NOT NULL,
    filter_reason TEXT,
    filter_detail TEXT,
    routing_json TEXT,
    invalid_drafts_json TEXT NOT NULL,
    candidate_ids_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, event_id, pipeline_version)
);
CREATE INDEX IF NOT EXISTS idx_results_verdict ON pipeline_results (workspace_id, verdict, created_at);
CREATE TABLE IF NOT EXISTS coordination_candidates (
    workspace_id TEXT NOT NULL,
    candidate_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    provider TEXT NOT NULL,
    deterministic INTEGER NOT NULL,
    draft_json TEXT NOT NULL,
    reasons_json TEXT NOT NULL,
    pipeline_version TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, candidate_id)
);
CREATE INDEX IF NOT EXISTS idx_candidates_filter ON coordination_candidates (workspace_id, status, kind, created_at);
CREATE INDEX IF NOT EXISTS idx_candidates_event ON coordination_candidates (workspace_id, event_id);
"""


def _routing_json(routing: RoutingDecision | None) -> str | None:
    if routing is None:
        return None
    return json.dumps(
        {
            "task_type": routing.task_type.value,
            "complexity": routing.complexity.value,
            "provider": routing.provider,
            "deterministic": routing.deterministic,
            "fallback_used": routing.fallback_used,
            "reasons": list(routing.reasons),
        }
    )


def _routing(raw: str | None) -> RoutingDecision | None:
    if raw is None:
        return None
    data = json.loads(raw)
    return RoutingDecision(
        task_type=TaskType(data["task_type"]),
        complexity=Complexity(data["complexity"]),
        provider=data["provider"],
        deterministic=data["deterministic"],
        fallback_used=data["fallback_used"],
        reasons=tuple(data["reasons"]),
    )


def _result(row: sqlite3.Row) -> PipelineResult:
    return PipelineResult(
        workspace_id=row["workspace_id"],
        event_id=UUID(row["event_id"]),
        verdict=FilterVerdict(row["verdict"]),
        filter_reason=NoiseReason(row["filter_reason"]) if row["filter_reason"] else None,
        filter_detail=row["filter_detail"],
        routing=_routing(row["routing_json"]),
        invalid_drafts=tuple(json.loads(row["invalid_drafts_json"])),
        candidate_ids=tuple(json.loads(row["candidate_ids_json"])),
        pipeline_version=row["pipeline_version"],
        created_at=datetime.fromisoformat(row["created_at"]),
    )


def _candidate(row: sqlite3.Row) -> CoordinationCandidate:
    return CoordinationCandidate(
        candidate_id=row["candidate_id"],
        workspace_id=row["workspace_id"],
        draft=CandidateDraft.model_validate_json(row["draft_json"]),
        status=CandidateStatus(row["status"]),
        reasons=tuple(
            VerificationDetail(VerificationReason(item["reason"]), item["detail"])
            for item in json.loads(row["reasons_json"])
        ),
        provider=row["provider"],
        deterministic=bool(row["deterministic"]),
        pipeline_version=row["pipeline_version"],
        created_at=datetime.fromisoformat(row["created_at"]),
    )


class SqliteIntelligenceStore:
    def __init__(self, path: str) -> None:
        self._lock = threading.Lock()
        self._connection = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.executescript(SCHEMA)

    async def _run(self, operation: Callable[[sqlite3.Connection], T]) -> T:
        def locked() -> T:
            with self._lock:
                self._connection.execute("BEGIN IMMEDIATE")
                try:
                    result = operation(self._connection)
                except BaseException:
                    self._connection.execute("ROLLBACK")
                    raise
                self._connection.execute("COMMIT")
                return result

        return await asyncio.to_thread(locked)

    async def save_result(self, result: PipelineResult, candidates: list[CoordinationCandidate]) -> bool:
        now = datetime.now(timezone.utc).isoformat()

        def operation(conn: sqlite3.Connection) -> bool:
            cursor = conn.execute(
                "INSERT INTO pipeline_results (workspace_id, event_id, pipeline_version, verdict, filter_reason,"
                " filter_detail, routing_json, invalid_drafts_json, candidate_ids_json, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                (
                    result.workspace_id, str(result.event_id), result.pipeline_version, result.verdict.value,
                    result.filter_reason.value if result.filter_reason else None, result.filter_detail,
                    _routing_json(result.routing), json.dumps(list(result.invalid_drafts)),
                    json.dumps(list(result.candidate_ids)), now,
                ),
            )
            if cursor.rowcount != 1:
                return False
            for candidate in candidates:
                conn.execute(
                    "INSERT INTO coordination_candidates (workspace_id, candidate_id, event_id, kind, status, provider,"
                    " deterministic, draft_json, reasons_json, pipeline_version, created_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                    (
                        candidate.workspace_id, candidate.candidate_id, str(candidate.draft.source_event_id),
                        candidate.draft.kind.value, candidate.status.value, candidate.provider,
                        int(candidate.deterministic), candidate.draft.model_dump_json(),
                        json.dumps([{"reason": r.reason.value, "detail": r.detail} for r in candidate.reasons]),
                        candidate.pipeline_version, now,
                    ),
                )
            return True

        return await self._run(operation)

    async def get_result(self, workspace_id: str, event_id: UUID) -> PipelineResult | None:
        def operation(conn: sqlite3.Connection) -> PipelineResult | None:
            row = conn.execute(
                "SELECT * FROM pipeline_results WHERE workspace_id=? AND event_id=? ORDER BY pipeline_version DESC",
                (workspace_id, str(event_id)),
            ).fetchone()
            return _result(row) if row else None

        return await self._run(operation)

    async def list_results(
        self, workspace_id: str, *, verdict: FilterVerdict | None = None, limit: int = 100
    ) -> list[PipelineResult]:
        def operation(conn: sqlite3.Connection) -> list[PipelineResult]:
            clauses, args = ["workspace_id=?"], [workspace_id]
            if verdict is not None:
                clauses.append("verdict=?")
                args.append(verdict.value)
            args.append(max(1, min(limit, 1000)))
            rows = conn.execute(
                f"SELECT * FROM pipeline_results WHERE {' AND '.join(clauses)} ORDER BY created_at, event_id LIMIT ?",
                args,
            ).fetchall()
            return [_result(row) for row in rows]

        return await self._run(operation)

    async def get_candidate(self, workspace_id: str, candidate_id: str) -> CoordinationCandidate | None:
        def operation(conn: sqlite3.Connection) -> CoordinationCandidate | None:
            row = conn.execute(
                "SELECT * FROM coordination_candidates WHERE workspace_id=? AND candidate_id=?",
                (workspace_id, candidate_id),
            ).fetchone()
            return _candidate(row) if row else None

        return await self._run(operation)

    async def list_candidates(
        self,
        workspace_id: str,
        *,
        status: CandidateStatus | None = None,
        kind: CandidateKind | None = None,
        event_id: UUID | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[CoordinationCandidate]:
        def operation(conn: sqlite3.Connection) -> list[CoordinationCandidate]:
            clauses: list[str] = ["workspace_id=?"]
            args: list[Any] = [workspace_id]
            for column, value in (("status", status), ("kind", kind)):
                if value is not None:
                    clauses.append(f"{column}=?")
                    args.append(value.value)
            if event_id is not None:
                clauses.append("event_id=?")
                args.append(str(event_id))
            args.extend([max(1, min(limit, 1000)), max(0, offset)])
            rows = conn.execute(
                f"SELECT * FROM coordination_candidates WHERE {' AND '.join(clauses)}"
                " ORDER BY created_at, candidate_id LIMIT ? OFFSET ?",
                args,
            ).fetchall()
            return [_candidate(row) for row in rows]

        return await self._run(operation)

    async def purge_derived(self, workspace_id: str, event_id: UUID, protected: set[str]) -> int:
        def operation(conn: sqlite3.Connection) -> int:
            conn.execute(
                "DELETE FROM pipeline_results WHERE workspace_id=? AND event_id=?", (workspace_id, str(event_id))
            )
            rows = conn.execute(
                "SELECT candidate_id FROM coordination_candidates WHERE workspace_id=? AND event_id=?",
                (workspace_id, str(event_id)),
            ).fetchall()
            removable = [row["candidate_id"] for row in rows if row["candidate_id"] not in protected]
            for candidate_id in removable:
                conn.execute(
                    "DELETE FROM coordination_candidates WHERE workspace_id=? AND candidate_id=?",
                    (workspace_id, candidate_id),
                )
            return len(removable)

        return await self._run(operation)

    async def close(self) -> None:
        def operation() -> None:
            with self._lock:
                self._connection.close()

        await asyncio.to_thread(operation)
