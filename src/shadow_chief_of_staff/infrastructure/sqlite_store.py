from __future__ import annotations

import asyncio
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Callable, TypeVar
from uuid import UUID, uuid4

from shadow_chief_of_staff.core.errors import EventNotFound, InvalidTransition
from shadow_chief_of_staff.core.events import NormalizedEvent, ProcessingStatus, QueueMessage
from shadow_chief_of_staff.core.ports import (
    Claim,
    FailureOutcome,
    InsertResult,
    ReplayRun,
    StoredEvent,
)

T = TypeVar("T")

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    source_platform TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    event_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending','processing','processed','dead_letter')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    seq INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (source_platform, workspace_id, source_event_id)
);
CREATE INDEX IF NOT EXISTS idx_events_workspace_status ON events (workspace_id, status, seq);
CREATE INDEX IF NOT EXISTS idx_events_workspace_channel ON events (workspace_id, channel_id, seq);
CREATE TABLE IF NOT EXISTS replay_runs (
    replay_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL REFERENCES events (event_id),
    workspace_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending','processing','processed','dead_letter')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_replay_workspace_status ON replay_runs (workspace_id, status);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _stored(row: sqlite3.Row) -> StoredEvent:
    return StoredEvent(
        event=NormalizedEvent.model_validate_json(row["event_json"]),
        status=ProcessingStatus(row["status"]),
        attempts=row["attempts"],
        last_error=row["last_error"],
        created_at=_parse(row["created_at"]),
        updated_at=_parse(row["updated_at"]),
        seq=row["seq"],
    )


def _replay(row: sqlite3.Row) -> ReplayRun:
    return ReplayRun(
        replay_id=UUID(row["replay_id"]),
        event_id=UUID(row["event_id"]),
        workspace_id=row["workspace_id"],
        status=ProcessingStatus(row["status"]),
        attempts=row["attempts"],
        last_error=row["last_error"],
        created_at=_parse(row["created_at"]),
    )


class SqliteEventStore:
    def __init__(self, path: str) -> None:
        self._lock = threading.Lock()
        self._connection = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA foreign_keys=ON")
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

    async def insert_if_absent(self, event: NormalizedEvent) -> InsertResult:
        platform, workspace, source_id = event.idempotency_key

        def operation(conn: sqlite3.Connection) -> InsertResult:
            now = _now()
            cursor = conn.execute(
                """
                INSERT INTO events (event_id, source_platform, workspace_id, source_event_id, channel_id,
                    event_type, occurred_at, received_at, payload_sha256, event_json, status, attempts,
                    seq, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0,
                    (SELECT COALESCE(MAX(seq), 0) + 1 FROM events), ?, ?)
                ON CONFLICT (source_platform, workspace_id, source_event_id) DO NOTHING
                """,
                (
                    str(event.event_id), platform, workspace, source_id, event.channel_id,
                    event.event_type.value, event.occurred_at.isoformat(), event.received_at.isoformat(),
                    event.provenance.raw_payload_sha256, event.model_dump_json(), now, now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM events WHERE source_platform=? AND workspace_id=? AND source_event_id=?",
                (platform, workspace, source_id),
            ).fetchone()
            created = cursor.rowcount == 1
            conflict = (not created) and row["payload_sha256"] != event.provenance.raw_payload_sha256
            return InsertResult(stored=_stored(row), created=created, payload_conflict=conflict)

        return await self._run(operation)

    async def get(self, workspace_id: str, event_id: UUID) -> StoredEvent:
        def operation(conn: sqlite3.Connection) -> StoredEvent:
            row = conn.execute(
                "SELECT * FROM events WHERE workspace_id=? AND event_id=?", (workspace_id, str(event_id))
            ).fetchone()
            if row is None:
                raise EventNotFound(str(event_id))
            return _stored(row)

        return await self._run(operation)

    async def list_events(
        self,
        workspace_id: str,
        *,
        status: ProcessingStatus | None = None,
        channel_id: str | None = None,
        limit: int = 100,
        after_created_at: datetime | None = None,
    ) -> list[StoredEvent]:
        def operation(conn: sqlite3.Connection) -> list[StoredEvent]:
            clauses = ["workspace_id=?"]
            args: list[Any] = [workspace_id]
            if status is not None:
                clauses.append("status=?")
                args.append(status.value)
            if channel_id is not None:
                clauses.append("channel_id=?")
                args.append(channel_id)
            if after_created_at is not None:
                clauses.append("created_at>?")
                args.append(after_created_at.isoformat())
            args.append(max(1, min(limit, 1000)))
            rows = conn.execute(
                f"SELECT * FROM events WHERE {' AND '.join(clauses)} ORDER BY seq ASC LIMIT ?", args
            ).fetchall()
            return [_stored(row) for row in rows]

        return await self._run(operation)

    async def get_many(self, workspace_id: str, event_ids: list[UUID]) -> dict[UUID, StoredEvent]:
        def operation(conn: sqlite3.Connection) -> dict[UUID, StoredEvent]:
            found: dict[UUID, StoredEvent] = {}
            for start in range(0, len(event_ids), 500):
                chunk = [str(item) for item in event_ids[start : start + 500]]
                marks = ",".join("?" * len(chunk))
                rows = conn.execute(
                    f"SELECT * FROM events WHERE workspace_id=? AND event_id IN ({marks})", [workspace_id, *chunk]
                ).fetchall()
                found.update({UUID(row["event_id"]): _stored(row) for row in rows})
            return found

        return await self._run(operation)

    async def list_after_seq(self, workspace_id: str, after_seq: int, limit: int = 500) -> list[StoredEvent]:
        def operation(conn: sqlite3.Connection) -> list[StoredEvent]:
            rows = conn.execute(
                "SELECT * FROM events WHERE workspace_id=? AND seq>? ORDER BY seq ASC LIMIT ?",
                (workspace_id, after_seq, max(1, min(limit, 1000))),
            ).fetchall()
            return [_stored(row) for row in rows]

        return await self._run(operation)

    async def create_replay(self, workspace_id: str, event_id: UUID) -> ReplayRun:
        def operation(conn: sqlite3.Connection) -> ReplayRun:
            exists = conn.execute(
                "SELECT status FROM events WHERE workspace_id=? AND event_id=?", (workspace_id, str(event_id))
            ).fetchone()
            if exists is None:
                raise EventNotFound(str(event_id))
            if exists["status"] in ("pending", "processing"):
                raise InvalidTransition("event has not finished its original processing")
            now = _now()
            replay_id = uuid4()
            conn.execute(
                "INSERT INTO replay_runs (replay_id, event_id, workspace_id, status, attempts, created_at, updated_at)"
                " VALUES (?, ?, ?, 'pending', 0, ?, ?)",
                (str(replay_id), str(event_id), workspace_id, now, now),
            )
            return _replay(conn.execute("SELECT * FROM replay_runs WHERE replay_id=?", (str(replay_id),)).fetchone())

        return await self._run(operation)

    async def get_replay(self, workspace_id: str, replay_id: UUID) -> ReplayRun:
        def operation(conn: sqlite3.Connection) -> ReplayRun:
            row = conn.execute(
                "SELECT * FROM replay_runs WHERE workspace_id=? AND replay_id=?", (workspace_id, str(replay_id))
            ).fetchone()
            if row is None:
                raise EventNotFound(str(replay_id))
            return _replay(row)

        return await self._run(operation)

    @staticmethod
    def _target(message: QueueMessage) -> tuple[str, str, str]:
        if message.replay_id is None:
            return "events", "event_id", str(message.event_id)
        return "replay_runs", "replay_id", str(message.replay_id)

    async def claim(self, message: QueueMessage) -> Claim | None:
        table, key, value = self._target(message)

        def operation(conn: sqlite3.Connection) -> Claim | None:
            cursor = conn.execute(
                f"UPDATE {table} SET status='processing', attempts=attempts+1, updated_at=?"
                f" WHERE {key}=? AND workspace_id=? AND status='pending'",
                (_now(), value, message.workspace_id),
            )
            if cursor.rowcount != 1:
                return None
            attempts = conn.execute(f"SELECT attempts FROM {table} WHERE {key}=?", (value,)).fetchone()[0]
            event_row = conn.execute(
                "SELECT event_json FROM events WHERE event_id=? AND workspace_id=?",
                (str(message.event_id), message.workspace_id),
            ).fetchone()
            return Claim(
                event=NormalizedEvent.model_validate_json(event_row["event_json"]),
                attempt=attempts,
                replay_id=message.replay_id,
            )

        return await self._run(operation)

    async def complete(self, message: QueueMessage) -> None:
        table, key, value = self._target(message)

        def operation(conn: sqlite3.Connection) -> None:
            conn.execute(
                f"UPDATE {table} SET status='processed', last_error=NULL, updated_at=?"
                f" WHERE {key}=? AND workspace_id=? AND status='processing'",
                (_now(), value, message.workspace_id),
            )

        await self._run(operation)

    async def fail(self, message: QueueMessage, error: str, max_attempts: int) -> FailureOutcome:
        table, key, value = self._target(message)

        def operation(conn: sqlite3.Connection) -> FailureOutcome:
            row = conn.execute(
                f"SELECT attempts FROM {table} WHERE {key}=? AND workspace_id=? AND status='processing'",
                (value, message.workspace_id),
            ).fetchone()
            if row is None:
                raise InvalidTransition("work item is not being processed")
            exhausted = row["attempts"] >= max_attempts
            conn.execute(
                f"UPDATE {table} SET status=?, last_error=?, updated_at=? WHERE {key}=? AND workspace_id=?",
                ("dead_letter" if exhausted else "pending", error[:2000], _now(), value, message.workspace_id),
            )
            return FailureOutcome.DEAD_LETTER if exhausted else FailureOutcome.RETRY

        return await self._run(operation)

    async def release(self, message: QueueMessage) -> None:
        table, key, value = self._target(message)

        def operation(conn: sqlite3.Connection) -> None:
            conn.execute(
                f"UPDATE {table} SET status='pending', attempts=MAX(attempts-1, 0), updated_at=?"
                f" WHERE {key}=? AND workspace_id=? AND status='processing'",
                (_now(), value, message.workspace_id),
            )

        await self._run(operation)

    async def recover_unfinished(self) -> list[QueueMessage]:
        def operation(conn: sqlite3.Connection) -> list[QueueMessage]:
            now = _now()
            conn.execute("UPDATE events SET status='pending', updated_at=? WHERE status='processing'", (now,))
            conn.execute("UPDATE replay_runs SET status='pending', updated_at=? WHERE status='processing'", (now,))
            messages = [
                QueueMessage(event_id=UUID(row["event_id"]), workspace_id=row["workspace_id"])
                for row in conn.execute("SELECT event_id, workspace_id FROM events WHERE status='pending' ORDER BY seq")
            ]
            messages += [
                QueueMessage(
                    event_id=UUID(row["event_id"]),
                    workspace_id=row["workspace_id"],
                    replay_id=UUID(row["replay_id"]),
                )
                for row in conn.execute(
                    "SELECT replay_id, event_id, workspace_id FROM replay_runs WHERE status='pending' ORDER BY created_at"
                )
            ]
            return messages

        return await self._run(operation)

    async def requeue_dead_letter(self, workspace_id: str, event_id: UUID) -> QueueMessage:
        def operation(conn: sqlite3.Connection) -> QueueMessage:
            cursor = conn.execute(
                "UPDATE events SET status='pending', attempts=0, updated_at=?"
                " WHERE workspace_id=? AND event_id=? AND status='dead_letter'",
                (_now(), workspace_id, str(event_id)),
            )
            if cursor.rowcount != 1:
                raise InvalidTransition("event is not in dead letter")
            return QueueMessage(event_id=event_id, workspace_id=workspace_id)

        return await self._run(operation)

    async def close(self) -> None:
        def operation() -> None:
            with self._lock:
                self._connection.close()

        await asyncio.to_thread(operation)
