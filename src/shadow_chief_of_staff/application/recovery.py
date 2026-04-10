from __future__ import annotations

import logging
from dataclasses import dataclass, field
from uuid import UUID

from shadow_chief_of_staff.application.context import ContextService
from shadow_chief_of_staff.application.decisions import DecisionService
from shadow_chief_of_staff.application.intelligence import IntelligencePipeline
from shadow_chief_of_staff.core.errors import InvalidTransition
from shadow_chief_of_staff.core.events import ProcessingStatus, QueueMessage
from shadow_chief_of_staff.core.ports import EventQueue, EventStore, IntelligenceStore, ReplayRun
from shadow_chief_of_staff.infrastructure.sqlite_decision_store import SqliteDecisionStore

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RebuildSummary:
    events: int
    purged_candidates: int
    preserved_candidates: int


@dataclass(frozen=True)
class RecoverySummary:
    context_reindexed: int
    events_processed: int
    decisions_created: int
    decisions_expired: int
    events_requeued: int


@dataclass
class ReplayBatch:
    started: list[ReplayRun] = field(default_factory=list)
    skipped: list[tuple[UUID, str]] = field(default_factory=list)


class RecoveryService:
    def __init__(
        self,
        events: EventStore,
        queue: EventQueue,
        context: ContextService,
        pipeline: IntelligencePipeline,
        intelligence: IntelligenceStore,
        decision_store: SqliteDecisionStore,
        decisions: DecisionService,
    ) -> None:
        self._events = events
        self._queue = queue
        self._context = context
        self._pipeline = pipeline
        self._intelligence = intelligence
        self._decision_store = decision_store
        self._decisions = decisions

    async def recover(self, workspace_id: str) -> RecoverySummary:
        reindexed = await self._context.rebuild(workspace_id)
        processed = await self._pipeline.process_workspace(workspace_id)
        created = (await self._decisions.register_candidates(workspace_id)).created
        expired = len(await self._decisions.expire_due(workspace_id))
        requeued = 0
        for stored in await self._events.list_events(workspace_id, status=ProcessingStatus.PENDING, limit=1000):
            await self._queue.put(QueueMessage(event_id=stored.event.event_id, workspace_id=workspace_id))
            requeued += 1
        summary = RecoverySummary(reindexed, processed, created, expired, requeued)
        logger.info("workspace recovery finished", extra={"workspace_id": workspace_id, **summary.__dict__})
        return summary

    async def rebuild_intelligence(
        self, workspace_id: str, *, event_ids: list[UUID] | None = None, conversation_id: str | None = None
    ) -> RebuildSummary:
        if event_ids is None:
            if conversation_id is not None:
                conversation = await self._context.get_conversation(workspace_id, conversation_id)
                event_ids = [entry.event.event_id for entry in conversation.entries]
            else:
                event_ids = []
                after = 0
                while True:
                    batch = await self._events.list_after_seq(workspace_id, after, 500)
                    if not batch:
                        break
                    event_ids.extend(stored.event.event_id for stored in batch)
                    after = batch[-1].seq
        purged = preserved = 0
        for event_id in event_ids:
            protected = await self._decision_store.candidate_ids_for_event(workspace_id, event_id)
            preserved += len(protected)
            purged += await self._intelligence.purge_derived(workspace_id, event_id, protected)
            await self._pipeline.process_event(workspace_id, event_id)
            await self._decisions.register_candidates(workspace_id, event_id)
        logger.info(
            "intelligence rebuilt",
            extra={"workspace_id": workspace_id, "events": len(event_ids), "purged": purged, "preserved": preserved},
        )
        return RebuildSummary(len(event_ids), purged, preserved)

    async def _replay(self, workspace_id: str, event_ids: list[UUID], batch: ReplayBatch) -> ReplayBatch:
        for event_id in event_ids:
            try:
                run = await self._events.create_replay(workspace_id, event_id)
            except InvalidTransition as error:
                batch.skipped.append((event_id, str(error)))
                continue
            await self._queue.put(QueueMessage(event_id=event_id, workspace_id=workspace_id, replay_id=run.replay_id))
            batch.started.append(run)
        return batch

    async def replay_conversation(self, workspace_id: str, conversation_id: str) -> ReplayBatch:
        conversation = await self._context.get_conversation(workspace_id, conversation_id)
        return await self._replay(workspace_id, [entry.event.event_id for entry in conversation.entries], ReplayBatch())

    async def replay_range(self, workspace_id: str, after_seq: int = 0, up_to_seq: int | None = None) -> ReplayBatch:
        event_ids: list[UUID] = []
        cursor = after_seq
        while True:
            page = await self._events.list_after_seq(workspace_id, cursor, 500)
            if not page:
                break
            for stored in page:
                if up_to_seq is None or stored.seq <= up_to_seq:
                    event_ids.append(stored.event.event_id)
            cursor = page[-1].seq
            if up_to_seq is not None and cursor >= up_to_seq:
                break
        return await self._replay(workspace_id, event_ids, ReplayBatch())

    async def replay_status(self, workspace_id: str, runs: list[ReplayRun]) -> dict[str, object]:
        current = [await self._events.get_replay(workspace_id, run.replay_id) for run in runs]
        counts: dict[str, int] = {}
        for item in current:
            counts[item.status.value] = counts.get(item.status.value, 0) + 1
        failures = [
            {"replay_id": str(item.replay_id), "event_id": str(item.event_id), "attempts": item.attempts,
             "error": item.last_error}
            for item in current
            if item.status is ProcessingStatus.DEAD_LETTER
        ]
        return {"total": len(current), "by_status": counts, "failures": failures}
