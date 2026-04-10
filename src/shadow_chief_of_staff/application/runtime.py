from __future__ import annotations

from dataclasses import dataclass
import time
from datetime import datetime, timezone
from typing import Callable

from shadow_chief_of_staff.application.access import AccessService
from shadow_chief_of_staff.application.actions import ActionRegistry
from shadow_chief_of_staff.application.context import ContextService
from shadow_chief_of_staff.application.decisions import DecisionService
from shadow_chief_of_staff.application.execution import ExecutionService
from shadow_chief_of_staff.application.followups import FollowUpService
from shadow_chief_of_staff.application.ops import OpsService
from shadow_chief_of_staff.application.recovery import RecoveryService
from shadow_chief_of_staff.application.policy import PolicyConfig, PolicyEngine
from shadow_chief_of_staff.application.revalidation import Revalidator
from shadow_chief_of_staff.application.extraction import RuleBasedExtractor
from shadow_chief_of_staff.application.ingestion import IngestionService
from shadow_chief_of_staff.application.intelligence import IntelligencePipeline
from shadow_chief_of_staff.application.routing import ModelRouter
from shadow_chief_of_staff.application.processor import EventHandler, EventProcessor
from shadow_chief_of_staff.application.replay import ReplayService
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.auth import HmacTokenAuthenticator
from shadow_chief_of_staff.core.decisions import ACTION_FOR_KIND, Actor, ActionAdapter, ActionSpec
from shadow_chief_of_staff.core.errors import AuthenticationError
from shadow_chief_of_staff.core.events import ProcessingContext
from shadow_chief_of_staff.core.intelligence import ExtractionProvider, RoutingConstraints
from shadow_chief_of_staff.core.ports import ContextStore, EventStore, IntelligenceStore
from shadow_chief_of_staff.infrastructure.memory_queue import InMemoryEventQueue
from shadow_chief_of_staff.infrastructure.local_ledger import LocalLedgerAdapter
from shadow_chief_of_staff.infrastructure.metrics import Metrics
from shadow_chief_of_staff.infrastructure.sqlite_maintenance import ensure_schema_version
from shadow_chief_of_staff.infrastructure.sqlite_ops import SqliteOpsReader
from shadow_chief_of_staff.infrastructure.sqlite_decision_store import SqliteDecisionStore
from shadow_chief_of_staff.infrastructure.sqlite_followup_store import SqliteFollowUpStore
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
    decision_store: SqliteDecisionStore
    followup_store: SqliteFollowUpStore
    ledger: LocalLedgerAdapter
    access: AccessService
    decisions: DecisionService
    executor: ExecutionService
    followups: FollowUpService
    authenticator: HmacTokenAuthenticator | None
    metrics: Metrics
    ops_reader: SqliteOpsReader
    ops: OpsService
    recovery: RecoveryService

    def authenticate(self, token: str | None) -> Actor:
        if self.authenticator is None:
            raise AuthenticationError("authentication is not configured")
        return self.authenticator.authenticate(token)

    async def start(self) -> int:
        return await self.processor.start()

    async def drain(self) -> None:
        await self.queue.join()

    async def shutdown(self) -> None:
        await self.processor.stop()
        await self.store.close()
        await self.context_store.close()
        await self.intelligence_store.close()
        await self.decision_store.close()
        await self.followup_store.close()
        self.ledger.close()
        await self.ops_reader.close()


def build_runtime(
    settings: Settings,
    handler: EventHandler | None = None,
    providers: list[ExtractionProvider] | None = None,
    clock: Callable[[], datetime] | None = None,
    extra_actions: list[tuple[ActionSpec, ActionAdapter]] | None = None,
) -> Runtime:
    clock = clock or (lambda: datetime.now(timezone.utc))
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

    decision_store = SqliteDecisionStore(settings.database_path)
    followup_store = SqliteFollowUpStore(settings.database_path)
    ledger = LocalLedgerAdapter(settings.database_path)
    ensure_schema_version(settings.database_path)
    metrics = Metrics()
    ops_reader = SqliteOpsReader(settings.database_path)
    actions = ActionRegistry()
    for action_type in ACTION_FOR_KIND.values():
        actions.register(ActionSpec(action_type), ledger)
    for spec, adapter in extra_actions or []:
        actions.register(spec, adapter)
    policy = PolicyEngine(
        PolicyConfig(
            auto_action_types=tuple(n.strip() for n in settings.policy_auto_action_types.split(",") if n.strip()),
            calibrated_providers=tuple(n.strip() for n in settings.policy_calibrated_providers.split(",") if n.strip()),
            min_auto_score=settings.policy_min_auto_score,
        ),
        actions,
    )
    revalidator = Revalidator(store, intelligence_store, policy)
    decisions = DecisionService(
        decision_store, store, intelligence_store, policy, revalidator, clock, settings.decision_ttl_hours, metrics
    )

    async def pipeline_handler(processing: ProcessingContext) -> None:
        workspace_id, event_id = processing.event.workspace_id, processing.event.event_id
        started = time.perf_counter()
        result = await intelligence.process_event(workspace_id, event_id)
        metrics.observe("pipeline_intelligence_seconds", time.perf_counter() - started)
        if not result.reused:
            metrics.incr("pipeline_events", verdict=result.verdict.value)
            if result.candidate_ids:
                metrics.incr("pipeline_candidates", len(result.candidate_ids))
        started = time.perf_counter()
        await decisions.register_candidates(workspace_id, event_id)
        metrics.observe("pipeline_registration_seconds", time.perf_counter() - started)

    queue = InMemoryEventQueue(maxsize=settings.queue_maxsize)
    processor = EventProcessor(store, queue, handler or pipeline_handler, settings, metrics)
    recovery = RecoveryService(store, queue, context, intelligence, intelligence_store, decision_store, decisions)
    return Runtime(
        settings=settings,
        store=store,
        queue=queue,
        ingestion=IngestionService(store, queue, [WebhookAdapter(
            settings.webhook_secret,
            require_timestamp=settings.webhook_require_timestamp,
            tolerance_seconds=settings.webhook_tolerance_seconds,
        )]),
        replay=ReplayService(store, queue),
        processor=processor,
        context_store=context_store,
        context=context,
        intelligence_store=intelligence_store,
        intelligence=intelligence,
        decision_store=decision_store,
        followup_store=followup_store,
        ledger=ledger,
        access=AccessService(decision_store, clock),
        decisions=decisions,
        executor=ExecutionService(
            decision_store, revalidator, actions, clock, settings.execution_timeout_seconds,
            settings.execution_lease_seconds, metrics,
        ),
        followups=FollowUpService(
            decision_store, followup_store, intelligence_store, store, context, clock,
            settings.followup_after_hours, settings.followup_deadline_window_hours,
        ),
        authenticator=(
            HmacTokenAuthenticator(settings.auth_secret, max_ttl_seconds=settings.auth_max_token_ttl_seconds)
            if settings.auth_secret
            else None
        ),
        metrics=metrics,
        ops_reader=ops_reader,
        ops=OpsService(ops_reader, queue, processor, metrics, settings, clock),
        recovery=recovery,
    )
