from __future__ import annotations

from dataclasses import dataclass

from shadow_chief_of_staff.application.context import ContextService
from shadow_chief_of_staff.application.extraction import RuleBasedExtractor
from shadow_chief_of_staff.application.ingestion import IngestionService
from shadow_chief_of_staff.application.intelligence import IntelligencePipeline
from shadow_chief_of_staff.application.routing import ModelRouter
from shadow_chief_of_staff.application.processor import EventHandler, EventProcessor
from shadow_chief_of_staff.application.replay import ReplayService
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.events import ProcessingContext
from shadow_chief_of_staff.core.intelligence import ExtractionProvider, RoutingConstraints
from shadow_chief_of_staff.core.ports import ContextStore, EventStore, IntelligenceStore
from shadow_chief_of_staff.infrastructure.memory_queue import InMemoryEventQueue
from shadow_chief_of_staff.infrastructure.sqlite_context_store import SqliteContextStore
from shadow_chief_of_staff.infrastructure.sqlite_intelligence_store import SqliteIntelligenceStore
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
    intelligence_store: IntelligenceStore
    intelligence: IntelligencePipeline

    async def start(self) -> int:
        return await self.processor.start()

    async def drain(self) -> None:
        await self.queue.join()

    async def shutdown(self) -> None:
        await self.processor.stop()
        await self.store.close()
        await self.context_store.close()
        await self.intelligence_store.close()


def build_runtime(
    settings: Settings, handler: EventHandler | None = None, providers: list[ExtractionProvider] | None = None
) -> Runtime:
    store = SqliteEventStore(settings.database_path)
    context_store = SqliteContextStore(settings.database_path)
    context = ContextService(store, context_store)

    intelligence_store = SqliteIntelligenceStore(settings.database_path)
    constraints = RoutingConstraints(
        require_deterministic=settings.routing_require_deterministic,
        allowed_providers=tuple(name.strip() for name in settings.routing_allowed_providers.split(",") if name.strip()),
    )
    router = ModelRouter([*(providers or []), RuleBasedExtractor()], constraints)
    intelligence = IntelligencePipeline(store, context, intelligence_store, router)

    async def pipeline_handler(processing: ProcessingContext) -> None:
        await intelligence.process_event(processing.event.workspace_id, processing.event.event_id)

    queue = InMemoryEventQueue(maxsize=settings.queue_maxsize)
    return Runtime(
        settings=settings,
        store=store,
        queue=queue,
        ingestion=IngestionService(store, queue, [WebhookAdapter(settings.webhook_secret)]),
        replay=ReplayService(store, queue),
        processor=EventProcessor(store, queue, handler or pipeline_handler, settings),
        context_store=context_store,
        context=context,
        intelligence_store=intelligence_store,
        intelligence=intelligence,
    )
