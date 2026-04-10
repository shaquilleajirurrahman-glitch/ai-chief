from __future__ import annotations

import asyncio
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Callable, TypeVar
from uuid import UUID

from shadow_chief_of_staff.core.context import (
    ConversationKind,
    ConversationSummary,
    IndexedEntry,
    Relation,
    RelationType,
    conversation_ref,
    relation_specs,
)
from shadow_chief_of_staff.core.errors import EventNotFound
from shadow_chief_of_staff.core.events import NormalizedEvent

T = TypeVar("T")

SCHEMA = """
CREATE TABLE IF NOT EXISTS conversations (
    workspace_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    conversation_key TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('thread','channel')),
    source_platform TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    thread_id TEXT,
    event_count INTEGER NOT NULL,
    first_occurred_at TEXT NOT NULL,
    last_occurred_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, conversation_id)
);
CREATE INDEX IF NOT EXISTS idx_conversations_channel ON conversations (workspace_id, channel_id);
CREATE TABLE IF NOT EXISTS conversation_events (
    workspace_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    source_platform TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, event_id),
    UNIQUE (workspace_id, source_platform, source_event_id),
    FOREIGN KEY (workspace_id, conversation_id) REFERENCES conversations (workspace_id, conversation_id)
);
CREATE INDEX IF NOT EXISTS idx_conversation_order
    ON conversation_events (workspace_id, conversation_id, occurred_at, source_event_id, event_id);
CREATE TABLE IF NOT EXISTS event_relations (
    workspace_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    relation_type TEXT NOT NULL,
    source_platform TEXT NOT NULL,
    target_source_event_id TEXT NOT NULL,
    target_event_id TEXT,
    PRIMARY KEY (workspace_id, event_id, relation_type)
);
CREATE INDEX IF NOT EXISTS idx_relations_target
    ON event_relations (workspace_id, source_platform, target_source_event_id);
CREATE INDEX IF NOT EXISTS idx_relations_target_event ON event_relations (workspace_id, target_event_id);
CREATE TABLE IF NOT EXISTS context_checkpoints (
    workspace_id TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL
);
"""


def _utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _summary(row: sqlite3.Row) -> ConversationSummary:
    return ConversationSummary(
        workspace_id=row["workspace_id"],
        conversation_id=row["conversation_id"],
        kind=ConversationKind(row["kind"]),
        source_platform=row["source_platform"],
        channel_id=row["channel_id"],
        thread_id=row["thread_id"],
        event_count=row["event_count"],
        first_occurred_at=datetime.fromisoformat(row["first_occurred_at"]),
        last_occurred_at=datetime.fromisoformat(row["last_occurred_at"]),
    )


def _entry(row: sqlite3.Row) -> IndexedEntry:
    return IndexedEntry(
        event_id=UUID(row["event_id"]),
        source_event_id=row["source_event_id"],
        occurred_at=datetime.fromisoformat(row["occurred_at"]),
        received_at=datetime.fromisoformat(row["received_at"]),
    )


class SqliteContextStore:
    def __init__(self, path: str) -> None:
        self._lock = threading.Lock()
        self._connection = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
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

    async def index_event(self, event: NormalizedEvent) -> bool:
        ref = conversation_ref(event)
        occurred = _utc(event.occurred_at)

        def operation(conn: sqlite3.Connection) -> bool:
            conn.execute(
                """
                INSERT INTO conversations (workspace_id, conversation_id, conversation_key, kind, source_platform,
                    channel_id, thread_id, event_count, first_occurred_at, last_occurred_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                ON CONFLICT (workspace_id, conversation_id) DO NOTHING
                """,
                (event.workspace_id, ref.conversation_id, ref.key, ref.kind.value, event.source_platform,
                 event.channel_id, event.thread_id, occurred, occurred),
            )
            cursor = conn.execute(
                """
                INSERT INTO conversation_events (workspace_id, event_id, conversation_id, source_platform,
                    source_event_id, occurred_at, received_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT DO NOTHING
                """,
                (event.workspace_id, str(event.event_id), ref.conversation_id, event.source_platform,
                 event.source_event_id, occurred, _utc(event.received_at)),
            )
            if cursor.rowcount != 1:
                return False
            conn.execute(
                """
                UPDATE conversations SET event_count = event_count + 1,
                    first_occurred_at = MIN(first_occurred_at, ?), last_occurred_at = MAX(last_occurred_at, ?)
                WHERE workspace_id=? AND conversation_id=?
                """,
                (occurred, occurred, event.workspace_id, ref.conversation_id),
            )
            for relation_type, target in relation_specs(event):
                resolved = conn.execute(
                    "SELECT event_id FROM conversation_events"
                    " WHERE workspace_id=? AND source_platform=? AND source_event_id=?",
                    (event.workspace_id, event.source_platform, target),
                ).fetchone()
                conn.execute(
                    "INSERT OR IGNORE INTO event_relations (workspace_id, event_id, relation_type, source_platform,"
                    " target_source_event_id, target_event_id) VALUES (?, ?, ?, ?, ?, ?)",
                    (event.workspace_id, str(event.event_id), relation_type.value, event.source_platform, target,
                     resolved["event_id"] if resolved else None),
                )
            conn.execute(
                "UPDATE event_relations SET target_event_id=?"
                " WHERE workspace_id=? AND source_platform=? AND target_source_event_id=?"
                " AND target_event_id IS NULL AND event_id != ?",
                (str(event.event_id), event.workspace_id, event.source_platform, event.source_event_id,
                 str(event.event_id)),
            )
            return True

        return await self._run(operation)

    async def get_conversation(self, workspace_id: str, conversation_id: str) -> ConversationSummary:
        def operation(conn: sqlite3.Connection) -> ConversationSummary:
            row = conn.execute(
                "SELECT * FROM conversations WHERE workspace_id=? AND conversation_id=?",
                (workspace_id, conversation_id),
            ).fetchone()
            if row is None:
                raise EventNotFound(conversation_id)
            return _summary(row)

        return await self._run(operation)

    async def conversation_of(self, workspace_id: str, event_id: UUID) -> ConversationSummary:
        def operation(conn: sqlite3.Connection) -> ConversationSummary:
            row = conn.execute(
                "SELECT c.* FROM conversations c JOIN conversation_events e"
                " ON e.workspace_id=c.workspace_id AND e.conversation_id=c.conversation_id"
                " WHERE e.workspace_id=? AND e.event_id=?",
                (workspace_id, str(event_id)),
            ).fetchone()
            if row is None:
                raise EventNotFound(str(event_id))
            return _summary(row)

        return await self._run(operation)

    async def list_conversations(
        self, workspace_id: str, *, channel_id: str | None = None, limit: int = 100
    ) -> list[ConversationSummary]:
        def operation(conn: sqlite3.Connection) -> list[ConversationSummary]:
            clauses = ["workspace_id=?"]
            args: list[Any] = [workspace_id]
            if channel_id is not None:
                clauses.append("channel_id=?")
                args.append(channel_id)
            args.append(max(1, min(limit, 1000)))
            rows = conn.execute(
                f"SELECT * FROM conversations WHERE {' AND '.join(clauses)}"
                " ORDER BY last_occurred_at DESC, conversation_id LIMIT ?",
                args,
            ).fetchall()
            return [_summary(row) for row in rows]

        return await self._run(operation)

    async def entries(
        self,
        workspace_id: str,
        conversation_id: str,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
        newest: bool = False,
    ) -> list[IndexedEntry]:
        def operation(conn: sqlite3.Connection) -> list[IndexedEntry]:
            clauses = ["workspace_id=?", "conversation_id=?"]
            args: list[Any] = [workspace_id, conversation_id]
            if start is not None:
                clauses.append("occurred_at>=?")
                args.append(_utc(start))
            if end is not None:
                clauses.append("occurred_at<=?")
                args.append(_utc(end))
            direction = "DESC" if newest else "ASC"
            sql = (
                f"SELECT * FROM conversation_events WHERE {' AND '.join(clauses)}"
                f" ORDER BY occurred_at {direction}, source_event_id {direction}, event_id {direction}"
            )
            if limit is not None:
                sql += " LIMIT ?"
                args.append(max(1, min(limit, 1000)))
            rows = conn.execute(sql, args).fetchall()
            entries = [_entry(row) for row in rows]
            return entries[::-1] if newest else entries

        return await self._run(operation)

    async def entries_around(
        self, workspace_id: str, event_id: UUID, before: int, after: int
    ) -> list[IndexedEntry]:
        def operation(conn: sqlite3.Connection) -> list[IndexedEntry]:
            anchor = conn.execute(
                "SELECT * FROM conversation_events WHERE workspace_id=? AND event_id=?",
                (workspace_id, str(event_id)),
            ).fetchone()
            if anchor is None:
                raise EventNotFound(str(event_id))
            key = (anchor["occurred_at"], anchor["source_event_id"], anchor["event_id"])
            base = "SELECT * FROM conversation_events WHERE workspace_id=? AND conversation_id=?"
            scope = [workspace_id, anchor["conversation_id"], *key]
            preceding = conn.execute(
                f"{base} AND (occurred_at, source_event_id, event_id) < (?, ?, ?)"
                " ORDER BY occurred_at DESC, source_event_id DESC, event_id DESC LIMIT ?",
                [*scope, max(0, min(before, 1000))],
            ).fetchall()
            following = conn.execute(
                f"{base} AND (occurred_at, source_event_id, event_id) > (?, ?, ?)"
                " ORDER BY occurred_at ASC, source_event_id ASC, event_id ASC LIMIT ?",
                [*scope, max(0, min(after, 1000))],
            ).fetchall()
            return [_entry(row) for row in [*reversed(preceding), anchor, *following]]

        return await self._run(operation)

    async def relations_for(self, workspace_id: str, event_ids: list[UUID]) -> list[Relation]:
        def operation(conn: sqlite3.Connection) -> list[Relation]:
            found: dict[tuple[str, str], sqlite3.Row] = {}
            for start in range(0, len(event_ids), 400):
                chunk = [str(item) for item in event_ids[start : start + 400]]
                marks = ",".join("?" * len(chunk))
                rows = conn.execute(
                    f"SELECT * FROM event_relations WHERE workspace_id=?"
                    f" AND (event_id IN ({marks}) OR target_event_id IN ({marks}))",
                    [workspace_id, *chunk, *chunk],
                ).fetchall()
                for row in rows:
                    found[(row["event_id"], row["relation_type"])] = row
            return [
                Relation(
                    event_id=UUID(row["event_id"]),
                    relation_type=RelationType(row["relation_type"]),
                    target_source_event_id=row["target_source_event_id"],
                    target_event_id=UUID(row["target_event_id"]) if row["target_event_id"] else None,
                )
                for _, row in sorted(found.items())
            ]

        return await self._run(operation)

    async def get_checkpoint(self, workspace_id: str) -> int:
        def operation(conn: sqlite3.Connection) -> int:
            row = conn.execute(
                "SELECT last_seq FROM context_checkpoints WHERE workspace_id=?", (workspace_id,)
            ).fetchone()
            return row["last_seq"] if row else 0

        return await self._run(operation)

    async def set_checkpoint(self, workspace_id: str, last_seq: int) -> None:
        def operation(conn: sqlite3.Connection) -> None:
            conn.execute(
                "INSERT INTO context_checkpoints (workspace_id, last_seq) VALUES (?, ?)"
                " ON CONFLICT (workspace_id) DO UPDATE SET last_seq=excluded.last_seq",
                (workspace_id, last_seq),
            )

        await self._run(operation)

    async def close(self) -> None:
        def operation() -> None:
            with self._lock:
                self._connection.close()

        await asyncio.to_thread(operation)
