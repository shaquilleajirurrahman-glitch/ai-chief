from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from datetime import datetime
from typing import Callable, TypeVar
from uuid import UUID

from shadow_chief_of_staff.core.decisions import EvidenceRef, FollowUp, FollowUpKind, FollowUpStatus
from shadow_chief_of_staff.infrastructure.sqlite_decision_store import parse, ts

T = TypeVar("T")

SCHEMA = """
CREATE TABLE IF NOT EXISTS follow_ups (
    workspace_id TEXT NOT NULL,
    followup_id TEXT NOT NULL,
    condition_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    candidate_id TEXT NOT NULL,
    decision_id TEXT,
    source_event_id TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    context_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    PRIMARY KEY (workspace_id, condition_key)
);
"""


def _followup(row: sqlite3.Row) -> FollowUp:
    return FollowUp(
        followup_id=row["followup_id"], workspace_id=row["workspace_id"], condition_key=row["condition_key"],
        kind=FollowUpKind(row["kind"]), conversation_id=row["conversation_id"], candidate_id=row["candidate_id"],
        decision_id=row["decision_id"], source_event_id=UUID(row["source_event_id"]),
        evidence=tuple(EvidenceRef(UUID(i["event_id"]), i["quote"]) for i in json.loads(row["evidence_json"])),
        reason=row["reason"], context=json.loads(row["context_json"]), status=FollowUpStatus(row["status"]),
        created_at=parse(row["created_at"]), resolved_at=parse(row["resolved_at"]),
    )


class SqliteFollowUpStore:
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

    async def sync(self, workspace_id: str, active: list[FollowUp], now: datetime) -> tuple[int, int]:
        def operation(conn) -> tuple[int, int]:
            created = 0
            for item in active:
                cursor = conn.execute(
                    "INSERT INTO follow_ups (workspace_id, followup_id, condition_key, kind, conversation_id, candidate_id,"
                    " decision_id, source_event_id, evidence_json, reason, context_json, status, created_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'suggested', ?) ON CONFLICT DO NOTHING",
                    (
                        workspace_id, item.followup_id, item.condition_key, item.kind.value, item.conversation_id,
                        item.candidate_id, item.decision_id, str(item.source_event_id),
                        json.dumps([{"event_id": str(e.event_id), "quote": e.quote} for e in item.evidence]),
                        item.reason, json.dumps(item.context), ts(now),
                    ),
                )
                created += cursor.rowcount
            keys = {item.condition_key for item in active}
            existing = [
                row["condition_key"]
                for row in conn.execute(
                    "SELECT condition_key FROM follow_ups WHERE workspace_id=? AND status='suggested'", (workspace_id,)
                )
            ]
            stale = [key for key in existing if key not in keys]
            resolved = 0
            for start in range(0, len(stale), 500):
                chunk = stale[start : start + 500]
                marks = ",".join("?" for _ in chunk)
                resolved += conn.execute(
                    f"UPDATE follow_ups SET status='resolved', resolved_at=? WHERE workspace_id=? AND status='suggested'"
                    f" AND condition_key IN ({marks})",
                    (ts(now), workspace_id, *chunk),
                ).rowcount
            return created, resolved

        return await self._run(operation)

    async def list(self, workspace_id: str, *, status: FollowUpStatus | None = None, limit: int = 200) -> list[FollowUp]:
        def operation(conn) -> list[FollowUp]:
            clauses, args = ["workspace_id=?"], [workspace_id]
            if status is not None:
                clauses.append("status=?")
                args.append(status.value)
            args.append(max(1, min(limit, 1000)))
            rows = conn.execute(
                f"SELECT * FROM follow_ups WHERE {' AND '.join(clauses)} ORDER BY created_at, condition_key LIMIT ?", args
            ).fetchall()
            return [_followup(row) for row in rows]

        return await self._run(operation)

    async def close(self) -> None:
        def operation() -> None:
            with self._lock:
                self._connection.close()

        await asyncio.to_thread(operation)
