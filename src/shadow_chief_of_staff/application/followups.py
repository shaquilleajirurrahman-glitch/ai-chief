from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Callable
from uuid import UUID

from shadow_chief_of_staff.application.context import ContextService
from shadow_chief_of_staff.application.paging import collect
from shadow_chief_of_staff.core.context import conversation_ref
from shadow_chief_of_staff.core.decisions import (
    PENDING_REVIEW,
    Actor,
    Decision,
    DecisionStatus,
    EvidenceRef,
    FollowUp,
    FollowUpKind,
    FollowUpStatus,
    Permission,
)
from shadow_chief_of_staff.core.errors import AuthorizationDenied
from shadow_chief_of_staff.core.events import NormalizedEvent
from shadow_chief_of_staff.core.intelligence import CandidateKind, CandidateStatus, CoordinationCandidate
from shadow_chief_of_staff.core.ports import EventStore, IntelligenceStore
from shadow_chief_of_staff.infrastructure.sqlite_decision_store import SqliteDecisionStore
from shadow_chief_of_staff.infrastructure.sqlite_followup_store import SqliteFollowUpStore

ISO_DATE = re.compile(r"\b(\d{4})-(\d{2})-(\d{2})\b")
TODAY = re.compile(r"\b(today|hari ini|tonight|nanti malam)\b", re.IGNORECASE)
TOMORROW = re.compile(r"\b(tomorrow|besok)\b", re.IGNORECASE)
DONE_CUE = re.compile(r"\b(done|selesai|beres|completed|finished|sudah (?:dikirim|selesai|beres)|udah (?:dikirim|selesai|beres))\b", re.IGNORECASE)
BLOCKED_CUE = re.compile(r"\b(blocked|blocker|terhambat|tertahan|terblokir|stuck|menunggu|nunggu|waiting on)\b", re.IGNORECASE)
LATER_WINDOW = 50
CLOSED_DECISIONS = frozenset({DecisionStatus.REJECTED, DecisionStatus.CANCELLED, DecisionStatus.EXPIRED})


def signals_completion(event: NormalizedEvent) -> bool:
    return bool(event.content) and "?" not in event.content and bool(DONE_CUE.search(event.content))


def parse_due(text: str | None, base: datetime) -> datetime | None:
    if not text:
        return None
    base_date = base.astimezone(timezone.utc).date()
    end = lambda day: datetime.combine(day, time(23, 59, 59), tzinfo=timezone.utc)
    iso = ISO_DATE.search(text)
    if iso:
        try:
            return end(date(int(iso.group(1)), int(iso.group(2)), int(iso.group(3))))
        except ValueError:
            return None
    if TOMORROW.search(text):
        return end(base_date + timedelta(days=1))
    if TODAY.search(text):
        return end(base_date)
    return None


@dataclass(frozen=True)
class FollowUpSummary:
    created: int
    resolved: int
    active: int


class FollowUpService:
    def __init__(
        self,
        decisions: SqliteDecisionStore,
        followups: SqliteFollowUpStore,
        intelligence: IntelligenceStore,
        events: EventStore,
        context: ContextService,
        clock: Callable[[], datetime],
        after_hours: float,
        deadline_window_hours: float,
    ) -> None:
        self._decisions = decisions
        self._followups = followups
        self._intelligence = intelligence
        self._events = events
        self._context = context
        self._clock = clock
        self._after = timedelta(hours=after_hours)
        self._window = timedelta(hours=deadline_window_hours)

    async def evaluate(self, workspace_id: str, now: datetime | None = None) -> FollowUpSummary:
        now = now or self._clock()
        decisions = await collect(
            lambda limit, offset: self._decisions.list_decisions(workspace_id, limit=limit, offset=offset)
        )
        by_candidate = {decision.candidate_id: decision for decision in decisions}
        candidates = [
            candidate
            for candidate in await collect(
                lambda limit, offset: self._intelligence.list_candidates(workspace_id, limit=limit, offset=offset)
            )
            if candidate.status is not CandidateStatus.REJECTED
        ]
        found = await self._events.get_many(workspace_id, list({c.draft.source_event_id for c in candidates}))
        active: list[FollowUp] = []
        for candidate in candidates:
            stored = found.get(candidate.draft.source_event_id)
            if stored is None:
                continue
            active.extend(await self._for_candidate(workspace_id, candidate, stored.event, by_candidate.get(candidate.candidate_id), now))
        for decision in decisions:
            if decision.status in PENDING_REVIEW and now - decision.created_at >= self._after:
                active.append(
                    self._build(
                        workspace_id, FollowUpKind.DECISION_AWAITING_REVIEW, decision.decision_id, decision.conversation_id,
                        decision.candidate_id, decision, decision.source_event_id, decision.evidence,
                        f"decision has been {decision.status.value} since {decision.created_at.isoformat()}",
                        {"age_hours": round((now - decision.created_at).total_seconds() / 3600, 2), "now": now.isoformat()},
                    )
                )
        created, resolved = await self._followups.sync(workspace_id, active, now)
        return FollowUpSummary(created=created, resolved=resolved, active=len(active))

    async def _for_candidate(
        self, workspace_id: str, candidate: CoordinationCandidate, event: NormalizedEvent, decision: Decision | None, now: datetime
    ) -> list[FollowUp]:
        draft = candidate.draft
        if decision is not None and decision.status in CLOSED_DECISIONS:
            return []
        evidence = tuple(EvidenceRef(span.event_id, span.quote) for span in draft.evidence)
        conversation_id = conversation_ref(event).conversation_id
        later = await self._later_events(workspace_id, event.event_id)
        age = now - event.occurred_at
        base = {"age_hours": round(age.total_seconds() / 3600, 2), "now": now.isoformat(),
                "source_occurred_at": event.occurred_at.isoformat()}
        items: list[FollowUp] = []

        def add(kind: FollowUpKind, reason: str, extra: dict | None = None) -> None:
            items.append(
                self._build(workspace_id, kind, candidate.candidate_id, conversation_id, candidate.candidate_id, decision,
                            draft.source_event_id, evidence, reason, {**base, **(extra or {})})
            )

        if draft.kind in (CandidateKind.TASK, CandidateKind.COMMITMENT):
            completed = any(signals_completion(item) for item in later)
            if not completed:
                due = parse_due(draft.due_text, event.occurred_at)
                if due is not None and now > due:
                    add(FollowUpKind.OVERDUE_TASK, f"deadline {due.isoformat()} passed without a completion message", {"due_at": due.isoformat()})
                elif due is not None and due - now <= self._window:
                    add(FollowUpKind.APPROACHING_DEADLINE, f"deadline {due.isoformat()} is within {self._window}", {"due_at": due.isoformat()})
                elif due is None and age >= self._after:
                    add(FollowUpKind.UNRESOLVED_COMMITMENT, "no completion message and no resolved decision after the follow-up delay")
                if BLOCKED_CUE.search(draft.summary):
                    add(FollowUpKind.BLOCKED_WORK, "work item mentions being blocked or waiting")
        elif draft.kind is CandidateKind.RISK:
            if not any(signals_completion(item) for item in later) and BLOCKED_CUE.search(draft.summary):
                add(FollowUpKind.BLOCKED_WORK, "risk mentions blocked or waiting work")
        elif draft.kind is CandidateKind.FOLLOW_UP_QUESTION:
            answered = any(item.sender.id != event.sender.id for item in later)
            if not answered and age >= self._after:
                add(FollowUpKind.UNANSWERED_QUESTION, "no reply from another participant after the follow-up delay")
        return items

    async def _later_events(self, workspace_id: str, event_id: UUID) -> list[NormalizedEvent]:
        window = await self._context.around(workspace_id, event_id, before=0, after=LATER_WINDOW)
        return [entry.event for entry in window.entries if entry.event.event_id != event_id]

    @staticmethod
    def _build(
        workspace_id, kind: FollowUpKind, subject_id: str, conversation_id: str, candidate_id: str,
        decision: Decision | None, source_event_id: UUID, evidence, reason: str, context: dict,
    ) -> FollowUp:
        key = f"{kind.value}:{subject_id}"
        return FollowUp(
            followup_id=hashlib.sha256(f"{workspace_id}\x1f{key}".encode()).hexdigest()[:32],
            workspace_id=workspace_id, condition_key=key, kind=kind, conversation_id=conversation_id,
            candidate_id=candidate_id, decision_id=decision.decision_id if decision else None,
            source_event_id=source_event_id, evidence=tuple(evidence), reason=reason, context=context,
        )

    async def list(self, actor: Actor, status: FollowUpStatus | None = None) -> list[FollowUp]:
        if not actor.is_valid:
            raise AuthorizationDenied("missing identity or workspace")
        await self._decisions.authorize(actor.workspace_id, actor, Permission.VIEW, "follow_up", "*", "followup.list", self._clock())
        return await self._followups.list(actor.workspace_id, status=status)
