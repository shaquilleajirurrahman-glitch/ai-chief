from __future__ import annotations

from datetime import datetime
from uuid import UUID

from shadow_chief_of_staff.core.events import ProcessingStatus, QueueMessage
from shadow_chief_of_staff.core.ports import EventQueue, EventStore, ReplayRun, StoredEvent


class ReplayService:
    def __init__(self, store: EventStore, queue: EventQueue) -> None:
        self._store = store
        self._queue = queue

    async def list_events(
        self,
        workspace_id: str,
        *,
        status: ProcessingStatus | None = None,
        channel_id: str | None = None,
        limit: int = 100,
        after_created_at: datetime | None = None,
    ) -> list[StoredEvent]:
        return await self._store.list_events(
            workspace_id, status=status, channel_id=channel_id, limit=limit, after_created_at=after_created_at
        )

    async def replay_event(self, workspace_id: str, event_id: UUID) -> ReplayRun:
        run = await self._store.create_replay(workspace_id, event_id)
        await self._queue.put(QueueMessage(event_id=event_id, workspace_id=workspace_id, replay_id=run.replay_id))
        return run

    async def replay_many(
        self,
        workspace_id: str,
        *,
        status: ProcessingStatus = ProcessingStatus.PROCESSED,
        channel_id: str | None = None,
        limit: int = 100,
    ) -> list[ReplayRun]:
        events = await self._store.list_events(workspace_id, status=status, channel_id=channel_id, limit=limit)
        return [await self.replay_event(workspace_id, stored.event.event_id) for stored in events]

    async def requeue_dead_letter(self, workspace_id: str, event_id: UUID) -> None:
        message = await self._store.requeue_dead_letter(workspace_id, event_id)
        await self._queue.put(message)
