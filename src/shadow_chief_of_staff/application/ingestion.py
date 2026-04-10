from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping
from uuid import UUID

from shadow_chief_of_staff.core.errors import UnknownAdapter
from shadow_chief_of_staff.core.events import NormalizedEvent, ProcessingStatus, QueueMessage
from shadow_chief_of_staff.core.ports import EventQueue, EventStore, PlatformAdapter

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class IngestResult:
    event_id: UUID
    created: bool
    status: ProcessingStatus
    payload_conflict: bool


class IngestionService:
    def __init__(self, store: EventStore, queue: EventQueue, adapters: list[PlatformAdapter]) -> None:
        self._store = store
        self._queue = queue
        self._adapters = {adapter.platform: adapter for adapter in adapters}

    async def ingest_raw(
        self, platform: str, raw: Mapping[str, Any], *, received_at: datetime | None = None
    ) -> IngestResult:
        adapter = self._adapters.get(platform)
        if adapter is None:
            raise UnknownAdapter(platform)
        return await self.ingest(adapter.normalize(raw, received_at=received_at))

    async def ingest_signed(
        self,
        platform: str,
        body: bytes,
        signature: str | None,
        *,
        received_at: datetime | None = None,
        timestamp: int | None = None,
    ) -> IngestResult:
        adapter = self._adapters.get(platform)
        if adapter is None or not hasattr(adapter, "normalize_signed"):
            raise UnknownAdapter(platform)
        return await self.ingest(adapter.normalize_signed(body, signature, received_at=received_at, timestamp=timestamp))

    async def ingest(self, event: NormalizedEvent) -> IngestResult:
        inserted = await self._store.insert_if_absent(event)
        stored = inserted.stored
        if inserted.created:
            await self._queue.put(QueueMessage(event_id=stored.event.event_id, workspace_id=stored.event.workspace_id))
        else:
            logger.info(
                "duplicate delivery ignored",
                extra={"workspace_id": event.workspace_id, "event_id": str(stored.event.event_id)},
            )
            if inserted.payload_conflict:
                logger.warning(
                    "duplicate delivery carried a different payload",
                    extra={"workspace_id": event.workspace_id, "event_id": str(stored.event.event_id)},
                )
        return IngestResult(
            event_id=stored.event.event_id,
            created=inserted.created,
            status=stored.status,
            payload_conflict=inserted.payload_conflict,
        )
