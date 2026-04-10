from __future__ import annotations

import hashlib
import json
from datetime import timedelta
from enum import StrEnum
from typing import Annotated, Self
from uuid import UUID, uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

FUTURE_SKEW = timedelta(minutes=5)
MAX_ATTRIBUTES = 32

PlatformName = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_-]{1,31}$")]
WorkspaceId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")]
SourceEventId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]
ChannelId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]
AttributeKey = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_.-]{0,63}$")]
Sha256Hex = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
AttributeValue = str | int | float | bool

SYNTHETIC_PREFIX = "synthetic:"


class EventType(StrEnum):
    MESSAGE_CREATED = "message_created"
    MESSAGE_UPDATED = "message_updated"
    MESSAGE_DELETED = "message_deleted"
    REACTION_ADDED = "reaction_added"


class ProcessingStatus(StrEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    PROCESSED = "processed"
    DEAD_LETTER = "dead_letter"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Sender(_Strict):
    id: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]
    display_name: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)] | None = None
    is_bot: bool = False


class Provenance(_Strict):
    adapter: PlatformName
    adapter_version: Annotated[str, StringConstraints(min_length=1, max_length=32)]
    raw_payload_sha256: Sha256Hex
    delivery_id: Annotated[str, StringConstraints(min_length=1, max_length=256)] | None = None
    source_event_id_synthetic: bool = False


class NormalizedEvent(_Strict):
    schema_version: int = Field(default=1, ge=1, le=1)
    event_id: UUID = Field(default_factory=uuid4)
    source_platform: PlatformName
    source_event_id: SourceEventId
    workspace_id: WorkspaceId
    channel_id: ChannelId
    thread_id: ChannelId | None = None
    sender: Sender
    event_type: EventType
    occurred_at: AwareDatetime
    received_at: AwareDatetime
    content: Annotated[str, StringConstraints(max_length=20000)] | None = None
    payload_ref: Annotated[str, StringConstraints(min_length=1, max_length=1024)] | None = None
    attributes: dict[AttributeKey, AttributeValue] = Field(default_factory=dict)
    provenance: Provenance

    @field_validator("attributes")
    @classmethod
    def _bounded_attributes(cls, value: dict[str, AttributeValue]) -> dict[str, AttributeValue]:
        if len(value) > MAX_ATTRIBUTES:
            raise ValueError(f"attributes may hold at most {MAX_ATTRIBUTES} entries")
        return value

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.occurred_at > self.received_at + FUTURE_SKEW:
            raise ValueError("occurred_at is in the future relative to received_at")
        if self.event_type in (EventType.MESSAGE_CREATED, EventType.MESSAGE_UPDATED):
            if self.content is None and self.payload_ref is None:
                raise ValueError("message events need content or payload_ref")
        if self.provenance.source_event_id_synthetic != self.source_event_id.startswith(SYNTHETIC_PREFIX):
            raise ValueError("source_event_id_synthetic must match the synthetic id prefix")
        return self

    @property
    def idempotency_key(self) -> tuple[str, str, str]:
        return (self.source_platform, self.workspace_id, self.source_event_id)


def synthetic_source_event_id(
    *,
    channel_id: str,
    sender_id: str,
    event_type: EventType,
    occurred_at: str,
    content: str | None,
) -> str:
    canonical = json.dumps(
        [channel_id, sender_id, event_type.value, occurred_at, content],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return SYNTHETIC_PREFIX + hashlib.sha256(canonical.encode()).hexdigest()


class QueueMessage(_Strict):
    event_id: UUID
    workspace_id: WorkspaceId
    replay_id: UUID | None = None


class ProcessingContext(_Strict):
    event: NormalizedEvent
    attempt: int
    replay_id: UUID | None = None

    @property
    def is_replay(self) -> bool:
        return self.replay_id is not None

    @property
    def idempotency_key(self) -> str:
        base = f"{self.event.workspace_id}:{self.event.event_id}"
        return base if self.replay_id is None else f"{base}:replay:{self.replay_id}"
