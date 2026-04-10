from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from datetime import datetime, timezone

from shadow_chief_of_staff.core.decisions import ActionOutcome, ActionRequest

SCHEMA = """
CREATE TABLE IF NOT EXISTS work_items (
    execution_key TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    decision_id TEXT NOT NULL,
    action_type TEXT NOT NULL,
    description TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_work_items_ws ON work_items (workspace_id, recorded_at);
"""


class LocalLedgerAdapter:
    def __init__(self, path: str) -> None:
        self._lock = threading.Lock()
        self._connection = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.executescript(SCHEMA)

    def _write(self, request: ActionRequest) -> ActionOutcome:
        with self._lock:
            self._connection.execute(
                "INSERT INTO work_items (execution_key, workspace_id, decision_id, action_type, description, payload_json,"
                " evidence_json, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                (
                    request.execution_key, request.workspace_id, request.decision_id, request.action_type,
                    request.description, json.dumps(request.payload),
                    json.dumps([{"event_id": str(e.event_id), "quote": e.quote} for e in request.evidence]),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            row = self._connection.execute(
                "SELECT workspace_id, decision_id FROM work_items WHERE execution_key=?", (request.execution_key,)
            ).fetchone()
        confirmed = row is not None and row["workspace_id"] == request.workspace_id and row["decision_id"] == request.decision_id
        return ActionOutcome(confirmed=confirmed, detail="recorded in local ledger" if confirmed else "ledger row mismatch",
                             result={"execution_key": request.execution_key})

    async def execute(self, request: ActionRequest) -> ActionOutcome:
        return await asyncio.to_thread(self._write, request)

    def list_items(self, workspace_id: str) -> list[dict]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT * FROM work_items WHERE workspace_id=? ORDER BY recorded_at, execution_key", (workspace_id,)
            ).fetchall()
        return [dict(row) for row in rows]

    def close(self) -> None:
        with self._lock:
            self._connection.close()
