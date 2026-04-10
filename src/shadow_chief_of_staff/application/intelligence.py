from __future__ import annotations

import logging
from uuid import UUID

from pydantic import ValidationError

from shadow_chief_of_staff.application.context import ContextService
from shadow_chief_of_staff.application.extraction import complexity_of
from shadow_chief_of_staff.application.noise import classify
from shadow_chief_of_staff.application.routing import ModelRouter
from shadow_chief_of_staff.application.verification import verify
from shadow_chief_of_staff.core.context import RelationType
from shadow_chief_of_staff.core.errors import EventNotFound
from shadow_chief_of_staff.core.events import NormalizedEvent
from shadow_chief_of_staff.core.intelligence import (
    PIPELINE_VERSION,
    CandidateDraft,
    CoordinationCandidate,
    ExtractionRequest,
    FilterVerdict,
    PipelineResult,
    TaskType,
)
from shadow_chief_of_staff.core.ports import EventStore, IntelligenceStore

logger = logging.getLogger(__name__)

PRECEDING_WINDOW = 20


class IntelligencePipeline:
    def __init__(
        self, events: EventStore, context: ContextService, store: IntelligenceStore, router: ModelRouter
    ) -> None:
        self._events = events
        self._context = context
        self._store = store
        self._router = router

    async def process_event(self, workspace_id: str, event_id: UUID) -> PipelineResult:
        existing = await self._store.get_result(workspace_id, event_id)
        if existing is not None and existing.pipeline_version == PIPELINE_VERSION:
            return PipelineResult(**{**existing.__dict__, "reused": True})
        stored = (await self._events.get_many(workspace_id, [event_id])).get(event_id)
        if stored is None:
            raise EventNotFound(str(event_id))
        event = stored.event
        await self._context.index(event)
        window = await self._context.around(workspace_id, event_id, before=PRECEDING_WINDOW, after=0)
        preceding = tuple(entry.event for entry in window.entries if entry.event.event_id != event_id)
        anchor = next(entry for entry in window.entries if entry.event.event_id == event_id)

        verdict = classify(event, preceding)
        if verdict.verdict is FilterVerdict.FILTERED:
            result = PipelineResult(
                workspace_id=workspace_id,
                event_id=event_id,
                verdict=FilterVerdict.FILTERED,
                filter_reason=verdict.reason,
                filter_detail=verdict.detail
                + (f" (matches {verdict.matched_event_id})" if verdict.matched_event_id else ""),
                routing=None,
                invalid_drafts=(),
                candidate_ids=(),
            )
            await self._store.save_result(result, [])
            return result

        related = await self._related_events(workspace_id, anchor.relations, event_id)
        request = ExtractionRequest(event=event, preceding=preceding, related=related)
        decision, provider = await self._router.route(TaskType.EXTRACTION, complexity_of(request))
        raw_drafts = await provider.extract(request)

        invalid: list[str] = []
        drafts: list[CandidateDraft] = []
        for raw in raw_drafts:
            try:
                drafts.append(CandidateDraft.model_validate(raw))
            except ValidationError as error:
                invalid.append(str(error)[:500])
        evidence_ids = {span.event_id for draft in drafts for span in draft.evidence} | {event_id}
        known = {key: value.event for key, value in (await self._events.get_many(workspace_id, list(evidence_ids))).items()}
        candidates: list[CoordinationCandidate] = []
        seen: set[str] = set()
        for draft in drafts:
            candidate = verify(workspace_id, draft, known, provider.name, provider.deterministic)
            if candidate.candidate_id not in seen:
                seen.add(candidate.candidate_id)
                candidates.append(candidate)
        result = PipelineResult(
            workspace_id=workspace_id,
            event_id=event_id,
            verdict=FilterVerdict.RELEVANT,
            filter_reason=None,
            filter_detail=None,
            routing=decision,
            invalid_drafts=tuple(invalid),
            candidate_ids=tuple(candidate.candidate_id for candidate in candidates),
        )
        await self._store.save_result(result, candidates)
        return result

    async def process_workspace(self, workspace_id: str) -> int:
        processed = 0
        after = 0
        while True:
            batch = await self._events.list_after_seq(workspace_id, after, 200)
            if not batch:
                return processed
            for stored in batch:
                if not (await self.process_event(workspace_id, stored.event.event_id)).reused:
                    processed += 1
            after = batch[-1].seq

    async def _related_events(self, workspace_id, relations, event_id: UUID) -> dict[UUID, NormalizedEvent]:
        targets = [
            relation.target_event_id
            for relation in relations
            if relation.event_id == event_id
            and relation.relation_type is RelationType.REPLY_TO
            and relation.target_event_id is not None
        ]
        if not targets:
            return {}
        found = await self._events.get_many(workspace_id, targets)
        return {key: value.event for key, value in found.items()}
