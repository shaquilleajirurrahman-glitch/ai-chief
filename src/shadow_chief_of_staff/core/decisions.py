from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from shadow_chief_of_staff.core.intelligence import CandidateKind, CandidateStatus

SYSTEM_PREFIX = "system:"
ACTOR_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:@-]{0,127}$")
_SEAL = object()


class DecisionStatus(StrEnum):
    PROPOSED = "proposed"
    UNDER_REVIEW = "under_review"
    APPROVED = "approved"
    REJECTED = "rejected"
    EXECUTED = "executed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    EXPIRED = "expired"


S = DecisionStatus
TRANSITIONS: dict[DecisionStatus, frozenset[DecisionStatus]] = {
    S.PROPOSED: frozenset({S.UNDER_REVIEW, S.APPROVED, S.REJECTED, S.CANCELLED, S.EXPIRED}),
    S.UNDER_REVIEW: frozenset({S.APPROVED, S.REJECTED, S.CANCELLED, S.EXPIRED}),
    S.APPROVED: frozenset({S.EXECUTED, S.FAILED, S.CANCELLED, S.EXPIRED}),
    S.FAILED: frozenset({S.APPROVED, S.CANCELLED, S.EXPIRED}),
    S.REJECTED: frozenset(),
    S.EXECUTED: frozenset(),
    S.CANCELLED: frozenset(),
    S.EXPIRED: frozenset(),
}
EXPIRABLE = frozenset({S.PROPOSED, S.UNDER_REVIEW, S.APPROVED, S.FAILED})
PENDING_REVIEW = frozenset({S.PROPOSED, S.UNDER_REVIEW})


class Permission(StrEnum):
    VIEW = "view"
    PROPOSE = "propose"
    REVIEW = "review"
    APPROVE = "approve"
    REJECT = "reject"
    CANCEL = "cancel"
    EXECUTE = "execute"
    ADMINISTER = "administer"


class Role(StrEnum):
    VIEWER = "viewer"
    PROPOSER = "proposer"
    REVIEWER = "reviewer"
    APPROVER = "approver"
    EXECUTOR = "executor"
    ADMIN = "admin"


P = Permission
ROLE_PERMISSIONS: dict[Role, frozenset[Permission]] = {
    Role.VIEWER: frozenset({P.VIEW}),
    Role.PROPOSER: frozenset({P.VIEW, P.PROPOSE}),
    Role.REVIEWER: frozenset({P.VIEW, P.REVIEW}),
    Role.APPROVER: frozenset({P.VIEW, P.REVIEW, P.APPROVE, P.REJECT, P.CANCEL}),
    Role.EXECUTOR: frozenset({P.VIEW, P.EXECUTE}),
    Role.ADMIN: frozenset(Permission),
}


def permissions_of(roles: set[Role] | frozenset[Role]) -> frozenset[Permission]:
    granted: set[Permission] = set()
    for role in roles:
        granted |= ROLE_PERMISSIONS[role]
    return frozenset(granted)


@dataclass(frozen=True)
class Actor:
    actor_id: str
    workspace_id: str
    _seal: object | None = field(default=None, repr=False, compare=False)

    @property
    def is_valid(self) -> bool:
        return (
            self._seal is _SEAL
            and bool(ACTOR_ID.match(self.actor_id))
            and bool(self.workspace_id.strip())
        )

    @property
    def is_system(self) -> bool:
        return self.is_valid and self.actor_id.startswith(SYSTEM_PREFIX)

    @classmethod
    def verified(cls, actor_id: str, workspace_id: str) -> "Actor":
        if actor_id.startswith(SYSTEM_PREFIX):
            raise ValueError("system identities cannot be verified from outside")
        return cls(actor_id, workspace_id, _SEAL)

    @classmethod
    def system(cls, workspace_id: str, name: str = "policy") -> "Actor":
        return cls(f"{SYSTEM_PREFIX}{name}", workspace_id, _SEAL)


class PolicyOutcome(StrEnum):
    AUTO_ELIGIBLE = "auto_eligible"
    REQUIRES_REVIEW = "requires_review"
    BLOCKED = "blocked"


class PolicyCode(StrEnum):
    CANDIDATE_REJECTED = "candidate_rejected"
    ACTION_NOT_ALLOWLISTED = "action_not_allowlisted"
    NEEDS_REVIEW_STATUS = "needs_review_status"
    INFERRED_BASIS = "inferred_basis"
    UNCERTAINTY = "uncertainty"
    CONFLICTING_EVIDENCE = "conflicting_evidence"
    HIGH_IMPACT = "high_impact"
    EXTERNAL_ACTION = "external_action"
    IRREVERSIBLE_ACTION = "irreversible_action"
    NOT_AUTO_ALLOWED = "not_auto_allowed"
    UNCALIBRATED_SCORE = "uncalibrated_score"
    BELOW_THRESHOLD = "below_threshold"
    HIGH_SEVERITY = "high_severity"


@dataclass(frozen=True)
class PolicyFinding:
    code: PolicyCode
    detail: str


@dataclass(frozen=True)
class PolicyEvaluation:
    outcome: PolicyOutcome
    findings: tuple[PolicyFinding, ...]
    extraction_score: float
    score_calibrated: bool
    evidence_status: CandidateStatus
    action_type: str


class ActionImpact(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


@dataclass(frozen=True)
class ActionSpec:
    action_type: str
    impact: ActionImpact = ActionImpact.LOW
    external: bool = False
    reversible: bool = True


ACTION_FOR_KIND: dict[CandidateKind, str] = {
    CandidateKind.TASK: "ledger.create_task",
    CandidateKind.COMMITMENT: "ledger.record_commitment",
    CandidateKind.RISK: "ledger.flag_risk",
    CandidateKind.DECISION: "ledger.record_decision",
    CandidateKind.FOLLOW_UP_QUESTION: "ledger.record_question",
}


@dataclass(frozen=True)
class EvidenceRef:
    event_id: UUID
    quote: str


@dataclass(frozen=True)
class Transition:
    seq: int
    from_status: DecisionStatus | None
    to_status: DecisionStatus
    actor_id: str
    reason: str | None
    at: datetime
    version: int


@dataclass(frozen=True)
class Decision:
    decision_id: str
    workspace_id: str
    conversation_id: str
    candidate_id: str
    source_event_id: UUID
    kind: CandidateKind
    action_type: str
    description: str
    evidence: tuple[EvidenceRef, ...]
    payload: dict[str, Any]
    status: DecisionStatus
    version: int
    policy_outcome: PolicyOutcome
    expires_at: datetime | None
    created_by: str
    created_at: datetime
    updated_at: datetime
    history: tuple[Transition, ...] = ()

    def last_transition_to(self, status: DecisionStatus) -> Transition | None:
        for item in reversed(self.history):
            if item.to_status is status:
                return item
        return None

    @property
    def approved_by(self) -> str | None:
        item = self.last_transition_to(DecisionStatus.APPROVED)
        return item.actor_id if item else None

    @property
    def executed_by(self) -> str | None:
        item = self.last_transition_to(DecisionStatus.EXECUTED)
        return item.actor_id if item else None


class ExecutionStatus(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"


@dataclass(frozen=True)
class Execution:
    execution_key: str
    workspace_id: str
    decision_id: str
    status: ExecutionStatus
    attempts: int
    lease_expires_at: datetime | None
    last_error: str | None
    result: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ExecutionAttempt:
    attempt: int
    actor_id: str
    status: ExecutionStatus
    error: str | None
    started_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class ActionRequest:
    execution_key: str
    workspace_id: str
    decision_id: str
    action_type: str
    description: str
    payload: dict[str, Any]
    evidence: tuple[EvidenceRef, ...]


@dataclass(frozen=True)
class ActionOutcome:
    confirmed: bool
    detail: str = ""
    result: dict[str, Any] = field(default_factory=dict)


class ActionAdapter(Protocol):
    async def execute(self, request: ActionRequest) -> ActionOutcome: ...


@dataclass(frozen=True)
class AuditRecord:
    audit_id: int
    workspace_id: str
    at: datetime
    actor_id: str
    action: str
    subject_type: str
    subject_id: str
    outcome: str
    detail: dict[str, Any]


class FollowUpKind(StrEnum):
    UNRESOLVED_COMMITMENT = "unresolved_commitment"
    OVERDUE_TASK = "overdue_task"
    APPROACHING_DEADLINE = "approaching_deadline"
    UNANSWERED_QUESTION = "unanswered_question"
    BLOCKED_WORK = "blocked_work"
    DECISION_AWAITING_REVIEW = "decision_awaiting_review"


class FollowUpStatus(StrEnum):
    SUGGESTED = "suggested"
    RESOLVED = "resolved"


@dataclass(frozen=True)
class FollowUp:
    followup_id: str
    workspace_id: str
    condition_key: str
    kind: FollowUpKind
    conversation_id: str
    candidate_id: str
    decision_id: str | None
    source_event_id: UUID
    evidence: tuple[EvidenceRef, ...]
    reason: str
    context: dict[str, Any]
    status: FollowUpStatus = FollowUpStatus.SUGGESTED
    created_at: datetime | None = None
    resolved_at: datetime | None = None
