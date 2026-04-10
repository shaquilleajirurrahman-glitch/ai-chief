from __future__ import annotations

from dataclasses import dataclass

from shadow_chief_of_staff.application.noise import normalize
from shadow_chief_of_staff.application.policy import PolicyEngine
from shadow_chief_of_staff.core.context import conversation_ref
from shadow_chief_of_staff.core.decisions import Decision, PolicyEvaluation, PolicyOutcome
from shadow_chief_of_staff.core.ports import EventStore, IntelligenceStore


@dataclass(frozen=True)
class Revalidation:
    problems: tuple[str, ...]
    evaluation: PolicyEvaluation | None

    @property
    def ok(self) -> bool:
        return not self.problems and self.evaluation is not None and self.evaluation.outcome is not PolicyOutcome.BLOCKED


class Revalidator:
    def __init__(self, events: EventStore, intelligence: IntelligenceStore, policy: PolicyEngine) -> None:
        self._events = events
        self._intelligence = intelligence
        self._policy = policy

    async def check(self, decision: Decision) -> Revalidation:
        problems: list[str] = []
        evaluation: PolicyEvaluation | None = None
        workspace_id = decision.workspace_id
        candidate = await self._intelligence.get_candidate(workspace_id, decision.candidate_id)
        if candidate is None:
            problems.append("candidate_missing")
        else:
            evaluation = self._policy.evaluate(candidate, decision.action_type)
            if evaluation.outcome is PolicyOutcome.BLOCKED:
                problems.extend(f"policy:{item.code.value}" for item in evaluation.findings)
        found = await self._events.get_many(workspace_id, [span.event_id for span in decision.evidence])
        for span in decision.evidence:
            stored = found.get(span.event_id)
            if stored is None or stored.event.workspace_id != workspace_id:
                problems.append(f"evidence_event_missing:{span.event_id}")
            elif conversation_ref(stored.event).conversation_id != decision.conversation_id:
                problems.append(f"evidence_outside_conversation:{span.event_id}")
            elif stored.event.content is None or normalize(span.quote) not in normalize(stored.event.content):
                problems.append(f"evidence_quote_missing:{span.event_id}")
        return Revalidation(tuple(problems), evaluation)
