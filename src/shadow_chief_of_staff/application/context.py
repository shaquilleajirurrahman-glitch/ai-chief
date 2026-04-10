from __future__ import annotations

from datetime import datetime, timedelta
from uuid import UUID

from shadow_chief_of_staff.core.context import (
    ContextEntry,
    ContextWindow,
    ConversationContext,
    ConversationSummary,
    IndexedEntry,
)
from shadow_chief_of_staff.core.errors import EventNotFound
from shadow_chief_of_staff.core.events import NormalizedEvent
from shadow_chief_of_staff.core.ports import ContextStore, EventStore

SYNC_BATCH = 500


class ContextService:
    def __init__(self, events: EventStore, contexts: ContextStore) -> None:
        self._events = events
        self._contexts = contexts

    async def index(self, event: NormalizedEvent) -> bool:
        return await self._contexts.index_event(event)

    async def sync(self, workspace_id: str) -> int:
        indexed = 0
        checkpoint = await self._contexts.get_checkpoint(workspace_id)
        while True:
            batch = await self._events.list_after_seq(workspace_id, checkpoint, SYNC_BATCH)
            if not batch:
                return indexed
            for stored in batch:
                if await self._contexts.index_event(stored.event):
                    indexed += 1
            checkpoint = batch[-1].seq
            await self._contexts.set_checkpoint(workspace_id, checkpoint)

    async def rebuild(self, workspace_id: str) -> int:
        await self._contexts.set_checkpoint(workspace_id, 0)
        return await self.sync(workspace_id)

    async def list_conversations(
        self, workspace_id: str, *, channel_id: str | None = None, limit: int = 100
    ) -> list[ConversationSummary]:
        return await self._contexts.list_conversations(workspace_id, channel_id=channel_id, limit=limit)

    async def conversation_of(self, workspace_id: str, event_id: UUID) -> ConversationSummary:
        return await self._contexts.conversation_of(workspace_id, event_id)

    async def get_conversation(
        self, workspace_id: str, conversation_id: str, *, limit: int | None = None
    ) -> ConversationContext:
        summary = await self._contexts.get_conversation(workspace_id, conversation_id)
        indexed = await self._contexts.entries(workspace_id, conversation_id, limit=limit)
        return ConversationContext(summary=summary, entries=await self._hydrate(workspace_id, indexed))

    async def recent(
        self, workspace_id: str, conversation_id: str, *, limit: int = 20, since: datetime | None = None
    ) -> tuple[ContextEntry, ...]:
        await self._contexts.get_conversation(workspace_id, conversation_id)
        indexed = await self._contexts.entries(workspace_id, conversation_id, start=since, limit=limit, newest=True)
        return await self._hydrate(workspace_id, indexed)

    async def window(
        self, workspace_id: str, conversation_id: str, start: datetime, end: datetime
    ) -> tuple[ContextEntry, ...]:
        await self._contexts.get_conversation(workspace_id, conversation_id)
        indexed = await self._contexts.entries(workspace_id, conversation_id, start=start, end=end)
        return await self._hydrate(workspace_id, indexed)

    async def around(self, workspace_id: str, event_id: UUID, *, before: int = 5, after: int = 5) -> ContextWindow:
        summary = await self._contexts.conversation_of(workspace_id, event_id)
        indexed = await self._contexts.entries_around(workspace_id, event_id, before, after)
        return ContextWindow(
            anchor_event_id=event_id, summary=summary, entries=await self._hydrate(workspace_id, indexed)
        )

    async def around_time(
        self,
        workspace_id: str,
        event_id: UUID,
        *,
        before: timedelta = timedelta(minutes=30),
        after: timedelta = timedelta(minutes=30),
    ) -> ContextWindow:
        summary = await self._contexts.conversation_of(workspace_id, event_id)
        anchor = (await self._events.get_many(workspace_id, [event_id])).get(event_id)
        if anchor is None:
            raise EventNotFound(str(event_id))
        moment = anchor.event.occurred_at
        indexed = await self._contexts.entries(
            workspace_id, summary.conversation_id, start=moment - before, end=moment + after
        )
        return ContextWindow(
            anchor_event_id=event_id, summary=summary, entries=await self._hydrate(workspace_id, indexed)
        )

    async def _hydrate(self, workspace_id: str, indexed: list[IndexedEntry]) -> tuple[ContextEntry, ...]:
        ids = [entry.event_id for entry in indexed]
        stored = await self._events.get_many(workspace_id, ids)
        relations = await self._contexts.relations_for(workspace_id, ids)
        entries: list[ContextEntry] = []
        for entry in indexed:
            if entry.event_id not in stored:
                raise EventNotFound(str(entry.event_id))
            related = tuple(r for r in relations if entry.event_id in (r.event_id, r.target_event_id))
            entries.append(ContextEntry(event=stored[entry.event_id].event, relations=related))
        return tuple(entries)
