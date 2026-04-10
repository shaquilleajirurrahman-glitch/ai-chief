from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from shadow_chief_of_staff.core.events import NormalizedEvent


class ConversationKind(StrEnum):
    THREAD = "thread"
    CHANNEL = "channel"


class RelationType(StrEnum):
    REPLY_TO = "reply_to"
    TARGETS = "targets"


ATTRIBUTE_RELATIONS: dict[str, RelationType] = {
    "reply_to": RelationType.REPLY_TO,
    "target_event_id": RelationType.TARGETS,
}


@dataclass(frozen=True)
class ConversationRef:
    kind: ConversationKind
    key: str
    conversation_id: str


def conversation_ref(event: NormalizedEvent) -> ConversationRef:
    if event.thread_id is not None:
        kind = ConversationKind.THREAD
        key = f"thread:{event.source_platform}:{event.channel_id}:{event.thread_id}"
    else:
        kind = ConversationKind.CHANNEL
        key = f"channel:{event.source_platform}:{event.channel_id}"
    digest = hashlib.sha256(f"{event.workspace_id}\x1f{key}".encode()).hexdigest()[:32]
    return ConversationRef(kind=kind, key=key, conversation_id=digest)


def relation_specs(event: NormalizedEvent) -> list[tuple[RelationType, str]]:
    specs: list[tuple[RelationType, str]] = []
    for attribute, relation_type in ATTRIBUTE_RELATIONS.items():
        target = event.attributes.get(attribute)
        if isinstance(target, str) and target and target != event.source_event_id:
            specs.append((relation_type, target))
    return specs


@dataclass(frozen=True)
class ConversationSummary:
    workspace_id: str
    conversation_id: str
    kind: ConversationKind
    source_platform: str
    channel_id: str
    thread_id: str | None
    event_count: int
    first_occurred_at: datetime
    last_occurred_at: datetime


@dataclass(frozen=True)
class IndexedEntry:
    event_id: UUID
    source_event_id: str
    occurred_at: datetime
    received_at: datetime


@dataclass(frozen=True)
class Relation:
    event_id: UUID
    relation_type: RelationType
    target_source_event_id: str
    target_event_id: UUID | None


@dataclass(frozen=True)
class ContextEntry:
    event: NormalizedEvent
    relations: tuple[Relation, ...]

    @property
    def ingestion_lag_seconds(self) -> float:
        return (self.event.received_at - self.event.occurred_at).total_seconds()


@dataclass(frozen=True)
class ConversationContext:
    summary: ConversationSummary
    entries: tuple[ContextEntry, ...]


@dataclass(frozen=True)
class ContextWindow:
    anchor_event_id: UUID
    summary: ConversationSummary
    entries: tuple[ContextEntry, ...]
