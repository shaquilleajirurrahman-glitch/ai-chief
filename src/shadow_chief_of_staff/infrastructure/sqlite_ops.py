from __future__ import annotations

import asyncio
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any

from shadow_chief_of_staff.infrastructure.sqlite_decision_store import ts


class SqliteOpsReader:
    def __init__(self, path: str) -> None:
        self._lock = threading.Lock()
        self._connection = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA query_only=ON")

    async def _read(self, operation):
        def locked():
            with self._lock:
                return operation(self._connection)

        return await asyncio.to_thread(locked)

    @staticmethod
    def _groups(conn, table: str, column: str, workspace_id: str | None, extra: str = "") -> dict[str, int]:
        where = "WHERE workspace_id=?" if workspace_id else "WHERE 1=1"
        args = (workspace_id,) if workspace_id else ()
        rows = conn.execute(f"SELECT {column} AS k, COUNT(*) AS c FROM {table} {where} {extra} GROUP BY {column}", args)
        return {row["k"]: row["c"] for row in rows}

    @staticmethod
    def _count(conn, sql: str, workspace_id: str | None, *extra) -> int:
        where = " AND workspace_id=?" if workspace_id else ""
        args = (*extra, workspace_id) if workspace_id else extra
        return conn.execute(sql.replace("{ws}", where), args).fetchone()[0]

    async def ping(self) -> bool:
        return bool(await self._read(lambda conn: conn.execute("SELECT 1").fetchone()[0] == 1))

    async def status(self, workspace_id: str | None, now: datetime | None = None) -> dict[str, Any]:
        stamp = ts(now or datetime.now(timezone.utc))

        def operation(conn) -> dict[str, Any]:
            groups = lambda table, column, extra="": self._groups(conn, table, column, workspace_id, extra)
            oldest = conn.execute(
                "SELECT MIN(created_at) FROM events WHERE status IN ('pending','processing')"
                + (" AND workspace_id=?" if workspace_id else ""),
                (workspace_id,) if workspace_id else (),
            ).fetchone()[0]
            return {
                "workspace_id": workspace_id,
                "events": groups("events", "status"),
                "oldest_unfinished_event_at": oldest,
                "replays": groups("replay_runs", "status"),
                "conversations": self._count(conn, "SELECT COUNT(*) FROM conversations WHERE 1=1{ws}", workspace_id),
                "context_indexed_events": self._count(conn, "SELECT COUNT(*) FROM conversation_events WHERE 1=1{ws}", workspace_id),
                "pipeline_results": groups("pipeline_results", "verdict"),
                "candidates": groups("coordination_candidates", "status"),
                "decisions": groups("decisions", "status"),
                "executions": groups("executions", "status"),
                "executions_with_expired_lease": self._count(
                    conn, "SELECT COUNT(*) FROM executions WHERE status='running' AND lease_expires_at<=?{ws}",
                    workspace_id, stamp,
                ),
                "follow_ups": groups("follow_ups", "status"),
                "audit_records": self._count(conn, "SELECT COUNT(*) FROM audit_log WHERE 1=1{ws}", workspace_id),
                "audit_denied_or_blocked": self._count(
                    conn, "SELECT COUNT(*) FROM audit_log WHERE outcome IN ('denied','blocked','stale','invalid'){ws}",
                    workspace_id,
                ),
                "ledger_items": self._count(conn, "SELECT COUNT(*) FROM work_items WHERE 1=1{ws}", workspace_id),
            }

        return await self._read(operation)

    async def consistency(self, workspace_id: str, now: datetime | None = None) -> dict[str, Any]:
        stamp = ts(now or datetime.now(timezone.utc))

        def operation(conn) -> dict[str, Any]:
            one = lambda sql, *args: conn.execute(sql, args).fetchone()[0]
            checkpoint = conn.execute(
                "SELECT last_seq FROM context_checkpoints WHERE workspace_id=?", (workspace_id,)
            ).fetchone()
            return {
                "workspace_id": workspace_id,
                "events": one("SELECT COUNT(*) FROM events WHERE workspace_id=?", workspace_id),
                "max_seq": one("SELECT COALESCE(MAX(seq),0) FROM events WHERE workspace_id=?", workspace_id),
                "context_checkpoint": checkpoint[0] if checkpoint else 0,
                "events_missing_context": one(
                    "SELECT COUNT(*) FROM events e WHERE e.workspace_id=? AND NOT EXISTS ("
                    "SELECT 1 FROM conversation_events c WHERE c.workspace_id=e.workspace_id AND c.event_id=e.event_id)",
                    workspace_id,
                ),
                "processed_events_without_pipeline_result": one(
                    "SELECT COUNT(*) FROM events e WHERE e.workspace_id=? AND e.status='processed' AND NOT EXISTS ("
                    "SELECT 1 FROM pipeline_results p WHERE p.workspace_id=e.workspace_id AND p.event_id=e.event_id)",
                    workspace_id,
                ),
                "unfinished_events": one(
                    "SELECT COUNT(*) FROM events WHERE workspace_id=? AND status IN ('pending','processing')", workspace_id
                ),
                "dead_letter_events": one(
                    "SELECT COUNT(*) FROM events WHERE workspace_id=? AND status='dead_letter'", workspace_id
                ),
                "candidates_without_decision_or_policy_record": one(
                    "SELECT COUNT(*) FROM coordination_candidates c WHERE c.workspace_id=? AND NOT EXISTS ("
                    "SELECT 1 FROM decisions d WHERE d.workspace_id=c.workspace_id AND d.candidate_id=c.candidate_id)"
                    " AND NOT EXISTS (SELECT 1 FROM policy_evaluations p WHERE p.workspace_id=c.workspace_id"
                    " AND p.subject_id=c.candidate_id AND p.stage='intake')",
                    workspace_id,
                ),
                "decisions_without_candidate": one(
                    "SELECT COUNT(*) FROM decisions d WHERE d.workspace_id=? AND NOT EXISTS ("
                    "SELECT 1 FROM coordination_candidates c WHERE c.workspace_id=d.workspace_id AND c.candidate_id=d.candidate_id)",
                    workspace_id,
                ),
                "executions_with_expired_lease": one(
                    "SELECT COUNT(*) FROM executions WHERE workspace_id=? AND status='running' AND lease_expires_at<=?",
                    workspace_id, stamp,
                ),
            }

        return await self._read(operation)

    async def close(self) -> None:
        def operation() -> None:
            with self._lock:
                self._connection.close()

        await asyncio.to_thread(operation)
