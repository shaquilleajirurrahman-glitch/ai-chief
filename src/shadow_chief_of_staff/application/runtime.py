from __future__ import annotations

from dataclasses import dataclass

from shadow_chief_of_staff.application.ingestion import IngestionService
from shadow_chief_of_staff.application.processor import EventHandler, EventProcessor
from shadow_chief_of_staff.application.replay import ReplayService
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.ports import EventStore
from shadow_chief_of_staff.infrastructure.memory_queue import InMemoryEventQueue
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

    async def start(self) -> int:
        return await self.processor.start()

    async def drain(self) -> None:
        await self.queue.join()

    async def shutdown(self) -> None:
        await self.processor.stop()
        await self.store.close()


def build_runtime(settings: Settings, handler: EventHandler) -> Runtime:
    store = SqliteEventStore(settings.database_path)
    queue = InMemoryEventQueue(maxsize=settings.queue_maxsize)
    return Runtime(
        settings=settings,
        store=store,
        queue=queue,
        ingestion=IngestionService(store, queue, [WebhookAdapter(settings.webhook_secret)]),
        replay=ReplayService(store, queue),
        processor=EventProcessor(store, queue, handler, settings),
    )
