from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, Protocol, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from shadow_chief_of_staff.core.events import NormalizedEvent

PIPELINE_VERSION = "1"

ShortText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]


class FilterVerdict(StrEnum):
    RELEVANT = "relevant"
    FILTERED = "filtered"


class NoiseReason(StrEnum):
    MESSAGE_DELETED = "message_deleted"
    REACTION_EVENT = "reaction_event"
    NO_INLINE_CONTENT = "no_inline_content"
    EMPTY_CONTENT = "empty_content"
    DUPLICATE_CONTENT = "duplicate_content"
    ACKNOWLEDGEMENT_ONLY = "acknowledgement_only"
    LOW_INFORMATION = "low_information"


@dataclass(frozen=True)
class FilterResult:
    verdict: FilterVerdict
    reason: NoiseReason | None = None
    detail: str | None = None
    matched_event_id: UUID | None = None


class CandidateKind(StrEnum):
    TASK = "task"
    COMMITMENT = "commitment"
    RISK = "risk"
    DECISION = "decision"
    FOLLOW_UP_QUESTION = "follow_up_question"


class EvidenceBasis(StrEnum):
    DIRECT = "direct"
    INFERRED = "inferred"


class Severity(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class UncertaintyFlag(StrEnum):
    MISSING_OWNER = "missing_owner"
    MISSING_DEADLINE = "missing_deadline"
    AMBIGUOUS_DEADLINE = "ambiguous_deadline"
    HEDGED_LANGUAGE = "hedged_language"
    CONFLICTING_EVIDENCE = "conflicting_evidence"
    INTERPRETATION_REQUIRED = "interpretation_required"


class CandidateStatus(StrEnum):
    VERIFIED = "verified"
    NEEDS_REVIEW = "needs_review"
    REJECTED = "rejected"


class VerificationReason(StrEnum):
    SOURCE_EVENT_NOT_FOUND = "source_event_not_found"
    EVIDENCE_EVENT_NOT_FOUND = "evidence_event_not_found"
    SOURCE_NOT_IN_EVIDENCE = "source_not_in_evidence"
    EVIDENCE_OUTSIDE_CONVERSATION = "evidence_outside_conversation"
    QUOTE_NOT_IN_EVENT = "quote_not_in_event"
    DIRECT_BASIS_USES_OTHER_EVENT = "direct_basis_uses_other_event"
    INFERRED_BASIS = "inferred_basis"
    UNCERTAINTY_FLAGS = "uncertainty_flags"
    LOW_SCORE = "low_score"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class EvidenceSpan(_Strict):
    event_id: UUID
    quote: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1000)]


class CandidateDraft(_Strict):
    kind: CandidateKind
    summary: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]
    source_event_id: UUID
    evidence: list[EvidenceSpan] = Field(min_length=1, max_length=5)
    basis: EvidenceBasis
    score: float = Field(ge=0.0, le=1.0)
    owner: ShortText | None = None
    due_text: ShortText | None = None
    severity: Severity | None = None
    uncertainty: list[UncertaintyFlag] = Field(default_factory=list, max_length=8)

    @model_validator(mode="after")
    def _kind_rules(self) -> Self:
        if self.kind is CandidateKind.COMMITMENT and self.owner is None:
            raise ValueError("a commitment needs an owner")
        if self.kind not in (CandidateKind.TASK, CandidateKind.COMMITMENT):
            if self.owner is not None or self.due_text is not None:
                raise ValueError("owner and due_text only apply to tasks and commitments")
        if self.severity is not None and self.kind is not CandidateKind.RISK:
            raise ValueError("severity only applies to risks")
        return self


@dataclass(frozen=True)
class VerificationDetail:
    reason: VerificationReason
    detail: str


@dataclass(frozen=True)
class CoordinationCandidate:
    candidate_id: str
    workspace_id: str
    draft: CandidateDraft
    status: CandidateStatus
    reasons: tuple[VerificationDetail, ...]
    provider: str
    deterministic: bool
    pipeline_version: str = PIPELINE_VERSION
    created_at: datetime | None = None


class TaskType(StrEnum):
    EXTRACTION = "extraction"


class Complexity(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


COMPLEXITY_ORDER = {Complexity.LOW: 0, Complexity.MEDIUM: 1, Complexity.HIGH: 2}


@dataclass(frozen=True)
class ExtractionRequest:
    event: NormalizedEvent
    preceding: tuple[NormalizedEvent, ...] = ()
    related: dict[UUID, NormalizedEvent] = field(default_factory=dict)


class ExtractionProvider(Protocol):
    name: str
    deterministic: bool
    task_types: frozenset[TaskType]
    max_complexity: Complexity

    async def available(self) -> bool: ...

    async def extract(self, request: ExtractionRequest) -> list[dict[str, Any]]: ...


class RoutingConstraints(_Strict):
    require_deterministic: bool = False
    allowed_providers: tuple[str, ...] = ()


@dataclass(frozen=True)
class RoutingDecision:
    task_type: TaskType
    complexity: Complexity
    provider: str
    deterministic: bool
    fallback_used: bool
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class PipelineResult:
    workspace_id: str
    event_id: UUID
    verdict: FilterVerdict
    filter_reason: NoiseReason | None
    filter_detail: str | None
    routing: RoutingDecision | None
    invalid_drafts: tuple[str, ...]
    candidate_ids: tuple[str, ...]
    pipeline_version: str = PIPELINE_VERSION
    created_at: datetime | None = None
    reused: bool = False
