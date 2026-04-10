from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Mapping, Protocol
from uuid import UUID

from shadow_chief_of_staff.core.context import ConversationSummary, IndexedEntry, Relation
from shadow_chief_of_staff.core.intelligence import CandidateKind, CandidateStatus, CoordinationCandidate, FilterVerdict, PipelineResult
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
    seq: int = 0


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

    async def get_many(self, workspace_id: str, event_ids: list[UUID]) -> dict[UUID, StoredEvent]: ...

    async def list_after_seq(self, workspace_id: str, after_seq: int, limit: int = 500) -> list[StoredEvent]: ...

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


class ContextStore(Protocol):
    async def index_event(self, event: NormalizedEvent) -> bool: ...

    async def get_conversation(self, workspace_id: str, conversation_id: str) -> ConversationSummary: ...

    async def conversation_of(self, workspace_id: str, event_id: UUID) -> ConversationSummary: ...

    async def list_conversations(
        self, workspace_id: str, *, channel_id: str | None = None, limit: int = 100
    ) -> list[ConversationSummary]: ...

    async def entries(
        self,
        workspace_id: str,
        conversation_id: str,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
        newest: bool = False,
    ) -> list[IndexedEntry]: ...

    async def entries_around(
        self, workspace_id: str, event_id: UUID, before: int, after: int
    ) -> list[IndexedEntry]: ...

    async def relations_for(self, workspace_id: str, event_ids: list[UUID]) -> list[Relation]: ...

    async def get_checkpoint(self, workspace_id: str) -> int: ...

    async def set_checkpoint(self, workspace_id: str, last_seq: int) -> None: ...

    async def close(self) -> None: ...


class IntelligenceStore(Protocol):
    async def save_result(self, result: PipelineResult, candidates: list[CoordinationCandidate]) -> bool: ...

    async def get_result(self, workspace_id: str, event_id: UUID) -> PipelineResult | None: ...

    async def list_results(
        self, workspace_id: str, *, verdict: FilterVerdict | None = None, limit: int = 100
    ) -> list[PipelineResult]: ...

    async def get_candidate(self, workspace_id: str, candidate_id: str) -> CoordinationCandidate | None: ...

    async def list_candidates(
        self,
        workspace_id: str,
        *,
        status: CandidateStatus | None = None,
        kind: CandidateKind | None = None,
        event_id: UUID | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[CoordinationCandidate]: ...

    async def purge_derived(self, workspace_id: str, event_id: UUID, protected: set[str]) -> int: ...

    async def close(self) -> None: ...
