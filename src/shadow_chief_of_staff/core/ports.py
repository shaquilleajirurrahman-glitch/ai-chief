from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Mapping, Protocol
from uuid import UUID

from shadow_chief_of_staff.core.events import (
    NormalizedEvent,
    ProcessingStatus,
    QueueMessage,
)


@dataclass(frozen=True)
class StoredEvent:
    event: NormalizedEvent
    status: ProcessingStatus
    attempts: int
    last_error: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class InsertResult:
    stored: StoredEvent
    created: bool
    payload_conflict: bool


@dataclass(frozen=True)
class ReplayRun:
    replay_id: UUID
    event_id: UUID
    workspace_id: str
    status: ProcessingStatus
    attempts: int
    last_error: str | None
    created_at: datetime


@dataclass(frozen=True)
class Claim:
    event: NormalizedEvent
    attempt: int
    replay_id: UUID | None


class FailureOutcome(StrEnum):
    RETRY = "retry"
    DEAD_LETTER = "dead_letter"


class EventStore(Protocol):
    async def insert_if_absent(self, event: NormalizedEvent) -> InsertResult: ...

    async def get(self, workspace_id: str, event_id: UUID) -> StoredEvent: ...

    async def list_events(
        self,
        workspace_id: str,
        *,
        status: ProcessingStatus | None = None,
        channel_id: str | None = None,
        limit: int = 100,
        after_created_at: datetime | None = None,
    ) -> list[StoredEvent]: ...

    async def create_replay(self, workspace_id: str, event_id: UUID) -> ReplayRun: ...

    async def get_replay(self, workspace_id: str, replay_id: UUID) -> ReplayRun: ...

    async def claim(self, message: QueueMessage) -> Claim | None: ...

    async def complete(self, message: QueueMessage) -> None: ...

    async def fail(self, message: QueueMessage, error: str, max_attempts: int) -> FailureOutcome: ...

    async def release(self, message: QueueMessage) -> None: ...

    async def recover_unfinished(self) -> list[QueueMessage]: ...

    async def requeue_dead_letter(self, workspace_id: str, event_id: UUID) -> QueueMessage: ...

    async def close(self) -> None: ...


class EventQueue(Protocol):
    async def put(self, message: QueueMessage) -> None: ...

    async def get(self) -> QueueMessage: ...

    def task_done(self) -> None: ...

    def qsize(self) -> int: ...


class PlatformAdapter(Protocol):
    platform: str

    def normalize(self, raw: Mapping[str, Any], *, received_at: datetime) -> NormalizedEvent: ...
