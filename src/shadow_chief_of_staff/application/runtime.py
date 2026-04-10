from __future__ import annotations

from dataclasses import dataclass

from shadow_chief_of_staff.application.context import ContextService
from shadow_chief_of_staff.application.ingestion import IngestionService
from shadow_chief_of_staff.application.processor import EventHandler, EventProcessor
from shadow_chief_of_staff.application.replay import ReplayService
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.events import ProcessingContext
from shadow_chief_of_staff.core.ports import ContextStore, EventStore
from shadow_chief_of_staff.infrastructure.memory_queue import InMemoryEventQueue
from shadow_chief_of_staff.infrastructure.sqlite_context_store import SqliteContextStore
from shadow_chief_of_staff.infrastructure.sqlite_store import SqliteEventStore
from shadow_chief_of_staff.integrations.webhook import WebhookAdapter


@dataclass
class Runtime:
    settings: Settings
    store: EventStore
    queue: InMemoryEventQueue
    ingestion: IngestionService
    replay: ReplayService
    processor: EventProcessor
    context_store: ContextStore
    context: ContextService

    async def start(self) -> int:
        return await self.processor.start()

    async def drain(self) -> None:
        await self.queue.join()

    async def shutdown(self) -> None:
        await self.processor.stop()
        await self.store.close()
        await self.context_store.close()


def build_runtime(settings: Settings, handler: EventHandler | None = None) -> Runtime:
    store = SqliteEventStore(settings.database_path)
    context_store = SqliteContextStore(settings.database_path)
    context = ContextService(store, context_store)

    async def indexing_handler(processing: ProcessingContext) -> None:
        await context.index(processing.event)

    queue = InMemoryEventQueue(maxsize=settings.queue_maxsize)
    return Runtime(
        settings=settings,
        store=store,
        queue=queue,
        ingestion=IngestionService(store, queue, [WebhookAdapter(settings.webhook_secret)]),
        replay=ReplayService(store, queue),
        processor=EventProcessor(store, queue, handler or indexing_handler, settings),
        context_store=context_store,
        context=context,
    )
