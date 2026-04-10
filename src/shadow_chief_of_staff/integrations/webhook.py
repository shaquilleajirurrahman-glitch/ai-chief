from __future__ import annotations

import hashlib
import hmac
import json
from datetime import datetime, timezone
from typing import Any, Mapping

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError

from shadow_chief_of_staff.core.errors import InvalidPayload, InvalidSignature
from shadow_chief_of_staff.core.events import (
    AttributeKey,
    AttributeValue,
    ChannelId,
    EventType,
    NormalizedEvent,
    Provenance,
    Sender,
    SourceEventId,
    WorkspaceId,
    synthetic_source_event_id,
)


class WebhookPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    workspace_id: WorkspaceId
    source_event_id: SourceEventId | None = None
    delivery_id: str | None = Field(default=None, min_length=1, max_length=256)
    channel_id: ChannelId
    thread_id: ChannelId | None = None
    sender: Sender
    event_type: EventType = EventType.MESSAGE_CREATED
    occurred_at: AwareDatetime
    content: str | None = Field(default=None, max_length=20000)
    payload_ref: str | None = Field(default=None, min_length=1, max_length=1024)
    attributes: dict[AttributeKey, AttributeValue] = Field(default_factory=dict)


def canonical_sha256(raw: Mapping[str, Any]) -> str:
    try:
        encoded = json.dumps(raw, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as error:
        raise InvalidPayload(f"payload is not canonical json: {error}") from error
    return hashlib.sha256(encoded.encode()).hexdigest()


def sign_body(secret: str, body: bytes) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


class WebhookAdapter:
    platform = "webhook"
    version = "1"

    def __init__(self, secret: str | None = None) -> None:
        self._secret = secret

    def normalize_signed(
        self, body: bytes, signature: str | None, *, received_at: datetime | None = None
    ) -> NormalizedEvent:
        if not self._secret:
            raise InvalidSignature("webhook secret is not configured")
        if not signature or not hmac.compare_digest(sign_body(self._secret, body), signature):
            raise InvalidSignature("signature mismatch")
        try:
            raw = json.loads(body)
        except json.JSONDecodeError as error:
            raise InvalidPayload(f"body is not valid json: {error}") from error
        if not isinstance(raw, dict):
            raise InvalidPayload("body must be a json object")
        return self.normalize(raw, received_at=received_at)

    def normalize(self, raw: Mapping[str, Any], *, received_at: datetime | None = None) -> NormalizedEvent:
        received = received_at or datetime.now(timezone.utc)
        digest = canonical_sha256(raw)
        try:
            payload = WebhookPayload.model_validate(dict(raw))
            synthetic = payload.source_event_id is None
            source_event_id = payload.source_event_id or synthetic_source_event_id(
                channel_id=payload.channel_id,
                sender_id=payload.sender.id,
                event_type=payload.event_type,
                occurred_at=payload.occurred_at.astimezone(timezone.utc).isoformat(),
                content=payload.content,
            )
            return NormalizedEvent(
                source_platform=self.platform,
                source_event_id=source_event_id,
                workspace_id=payload.workspace_id,
                channel_id=payload.channel_id,
                thread_id=payload.thread_id,
                sender=payload.sender,
                event_type=payload.event_type,
                occurred_at=payload.occurred_at.astimezone(timezone.utc),
                received_at=received.astimezone(timezone.utc),
                content=payload.content,
                payload_ref=payload.payload_ref,
                attributes=payload.attributes,
                provenance=Provenance(
                    adapter=self.platform,
                    adapter_version=self.version,
                    raw_payload_sha256=digest,
                    delivery_id=payload.delivery_id,
                    source_event_id_synthetic=synthetic,
                ),
            )
        except ValidationError as error:
            raise InvalidPayload(str(error)) from error
