from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable
from uuid import UUID

from shadow_chief_of_staff.application.paging import collect
from shadow_chief_of_staff.application.policy import PolicyEngine
from shadow_chief_of_staff.application.revalidation import Revalidator
from shadow_chief_of_staff.core.context import conversation_ref
from shadow_chief_of_staff.core.decisions import (
    ACTION_FOR_KIND,
    Actor,
    AuditRecord,
    Decision,
    DecisionStatus,
    EvidenceRef,
    Permission,
    PolicyOutcome,
)
from shadow_chief_of_staff.core.errors import (
    AuthorizationDenied,
    DecisionNotFound,
    EventNotFound,
    InvalidPayload,
    PolicyBlocked,
)
from shadow_chief_of_staff.core.intelligence import CoordinationCandidate
from shadow_chief_of_staff.core.ports import EventStore, IntelligenceStore
from shadow_chief_of_staff.infrastructure.metrics import Metrics
from shadow_chief_of_staff.infrastructure.sqlite_decision_store import SqliteDecisionStore

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RegisterSummary:
    created: int = 0
    auto_approved: int = 0
    blocked: int = 0
    existing: int = 0


MAX_REASON_LENGTH = 500


def clean_reason(reason: str | None) -> str | None:
    if reason is None:
        return None
    if len(reason) > MAX_REASON_LENGTH:
        raise InvalidPayload(f"reason exceeds {MAX_REASON_LENGTH} characters")
    return "".join(ch for ch in reason if ch.isprintable() or ch in "\n\t")


def decision_id_for(workspace_id: str, candidate_id: str) -> str:
    return hashlib.sha256(f"{workspace_id}\x1f{candidate_id}".encode()).hexdigest()[:32]


class DecisionService:
    def __init__(
        self,
        store: SqliteDecisionStore,
        events: EventStore,
        intelligence: IntelligenceStore,
        policy: PolicyEngine,
        revalidator: Revalidator,
        clock: Callable[[], datetime],
        ttl_hours: float,
        metrics: Metrics | None = None,
    ) -> None:
        self._metrics = metrics or Metrics()
        self._store = store
        self._events = events
        self._intelligence = intelligence
        self._policy = policy
        self._revalidator = revalidator
        self._clock = clock
        self._ttl = timedelta(hours=ttl_hours)

    async def _authorize(self, actor: Actor, permission: Permission, subject_type: str, subject_id: str, action: str) -> None:
        if not actor.is_valid:
            raise AuthorizationDenied("missing identity or workspace")
        await self._store.authorize(actor.workspace_id, actor, permission, subject_type, subject_id, action, self._clock())

    async def _register_one(self, workspace_id: str, candidate: CoordinationCandidate, creator: str) -> tuple[str, Decision | None]:
        existing = await self._store.get_decision_by_candidate(workspace_id, candidate.candidate_id)
        if existing is not None:
            return "existing", existing
        now = self._clock()
        action_type = ACTION_FOR_KIND[candidate.draft.kind]
        evaluation = self._policy.evaluate(candidate, action_type)
        if evaluation.outcome is PolicyOutcome.BLOCKED:
            await self._store.record_evaluation(workspace_id, candidate.candidate_id, "intake", evaluation, creator, now)
            return "blocked", None
        stored = (await self._events.get_many(workspace_id, [candidate.draft.source_event_id])).get(candidate.draft.source_event_id)
        if stored is None:
            raise EventNotFound(str(candidate.draft.source_event_id))
        draft = candidate.draft
        decision = Decision(
            decision_id=decision_id_for(workspace_id, candidate.candidate_id),
            workspace_id=workspace_id,
            conversation_id=conversation_ref(stored.event).conversation_id,
            candidate_id=candidate.candidate_id,
            source_event_id=draft.source_event_id,
            kind=draft.kind,
            action_type=action_type,
            description=draft.summary,
            evidence=tuple(EvidenceRef(span.event_id, span.quote) for span in draft.evidence),
            payload={
                "owner": draft.owner, "due_text": draft.due_text,
                "severity": draft.severity.value if draft.severity else None,
                "basis": draft.basis.value, "score": draft.score, "provider": candidate.provider,
                "uncertainty": [flag.value for flag in draft.uncertainty],
            },
            status=DecisionStatus.PROPOSED,
            version=1,
            policy_outcome=evaluation.outcome,
            expires_at=now + self._ttl,
            created_by=creator,
            created_at=now,
            updated_at=now,
        )
        stored_decision, created = await self._store.register(
            decision, evaluation, evaluation.outcome is PolicyOutcome.AUTO_ELIGIBLE, now
        )
        return ("created" if created else "existing"), stored_decision

    async def register_candidates(self, workspace_id: str, event_id: UUID | None = None) -> RegisterSummary:
        creator = Actor.system(workspace_id, "registry").actor_id
        counts = {"created": 0, "auto_approved": 0, "blocked": 0, "existing": 0}
        candidates = await collect(
            lambda limit, offset: self._intelligence.list_candidates(
                workspace_id, event_id=event_id, limit=limit, offset=offset
            )
        )
        for candidate in candidates:
            outcome, decision = await self._register_one(workspace_id, candidate, creator)
            counts[outcome] += 1
            if outcome == "created" and decision is not None and decision.status is DecisionStatus.APPROVED:
                counts["auto_approved"] += 1
        for name, value in counts.items():
            if value:
                self._metrics.incr(f"decisions_{name}", value)
        if counts["created"] or counts["blocked"]:
            logger.info("candidates registered", extra={"workspace_id": workspace_id, **{f"registered_{k}": v for k, v in counts.items()}})
        return RegisterSummary(**counts)

    async def propose(self, actor: Actor, candidate_id: str) -> Decision:
        await self._authorize(actor, Permission.PROPOSE, "candidate", candidate_id, "decision.propose")
        candidate = await self._intelligence.get_candidate(actor.workspace_id, candidate_id)
        if candidate is None:
            raise DecisionNotFound(f"candidate {candidate_id}")
        outcome, decision = await self._register_one(actor.workspace_id, candidate, actor.actor_id)
        if decision is None:
            raise PolicyBlocked(f"candidate {candidate_id} is blocked by policy")
        return decision

    async def get(self, actor: Actor, decision_id: str) -> Decision:
        await self._authorize(actor, Permission.VIEW, "decision", decision_id, "decision.view")
        decision = await self._store.get_decision(actor.workspace_id, decision_id)
        if decision is None:
            raise DecisionNotFound(decision_id)
        return decision

    async def list(self, actor: Actor, status: DecisionStatus | None = None, limit: int = 100) -> list[Decision]:
        await self._authorize(actor, Permission.VIEW, "decision", "*", "decision.list")
        return await self._store.list_decisions(actor.workspace_id, status=status, limit=limit)

    async def audit(self, actor: Actor, decision_id: str | None = None) -> list[AuditRecord]:
        await self._authorize(actor, Permission.VIEW, "audit", decision_id or "*", "audit.view")
        return await self._store.list_audit(actor.workspace_id, subject_id=decision_id)

    async def start_review(self, actor: Actor, decision_id: str, expected_version: int | None = None, reason: str | None = None) -> Decision:
        reason = clean_reason(reason)
        await self._authorize(actor, Permission.REVIEW, "decision", decision_id, "decision.under_review")
        return await self._store.transition(
            actor.workspace_id, decision_id, DecisionStatus.UNDER_REVIEW, actor, reason, expected_version,
            Permission.REVIEW, self._clock(),
        )

    async def approve(self, actor: Actor, decision_id: str, expected_version: int, reason: str | None = None) -> Decision:
        reason = clean_reason(reason)
        await self._authorize(actor, Permission.APPROVE, "decision", decision_id, "decision.approved")
        decision = await self._store.get_decision(actor.workspace_id, decision_id)
        if decision is None:
            raise DecisionNotFound(decision_id)
        if decision.status is not DecisionStatus.APPROVED:
            check = await self._revalidator.check(decision)
            if not check.ok:
                await self._store.record_audit(
                    actor.workspace_id, actor.actor_id, "decision.approved", "decision", decision_id, "blocked",
                    {"problems": list(check.problems)}, self._clock(),
                )
                raise PolicyBlocked(f"approval blocked: {', '.join(check.problems)}")
        result = await self._store.transition(
            actor.workspace_id, decision_id, DecisionStatus.APPROVED, actor, reason, expected_version,
            Permission.APPROVE, self._clock(),
        )
        self._metrics.incr("decision_transitions", to="approved")
        logger.info("decision approved", extra={"workspace_id": actor.workspace_id, "decision_id": decision_id, "actor_id": actor.actor_id})
        return result

    async def reject(self, actor: Actor, decision_id: str, expected_version: int | None = None, reason: str | None = None) -> Decision:
        reason = clean_reason(reason)
        await self._authorize(actor, Permission.REJECT, "decision", decision_id, "decision.rejected")
        result = await self._store.transition(
            actor.workspace_id, decision_id, DecisionStatus.REJECTED, actor, reason, expected_version,
            Permission.REJECT, self._clock(),
        )
        self._metrics.incr("decision_transitions", to="rejected")
        logger.info("decision rejected", extra={"workspace_id": actor.workspace_id, "decision_id": decision_id, "actor_id": actor.actor_id})
        return result

    async def cancel(self, actor: Actor, decision_id: str, expected_version: int | None = None, reason: str | None = None) -> Decision:
        reason = clean_reason(reason)
        await self._authorize(actor, Permission.CANCEL, "decision", decision_id, "decision.cancelled")
        return await self._store.transition(
            actor.workspace_id, decision_id, DecisionStatus.CANCELLED, actor, reason, expected_version,
            Permission.CANCEL, self._clock(),
        )

    async def expire_due(self, workspace_id: str) -> list[str]:
        return await self._store.expire_due(workspace_id, self._clock())
