from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID

from shadow_chief_of_staff.application.noise import normalize
from shadow_chief_of_staff.core.context import conversation_ref
from shadow_chief_of_staff.core.events import NormalizedEvent
from shadow_chief_of_staff.core.intelligence import (
    CandidateDraft,
    CandidateStatus,
    CoordinationCandidate,
    EvidenceBasis,
    VerificationDetail,
    VerificationReason,
)

import hashlib

REVIEW_SCORE_FLOOR = 0.5


def candidate_id(workspace_id: str, draft: CandidateDraft, provider: str) -> str:
    quotes = "\x1e".join(f"{span.event_id}:{normalize(span.quote)}" for span in draft.evidence)
    material = "\x1f".join([workspace_id, draft.kind.value, str(draft.source_event_id), normalize(draft.summary), quotes, provider])
    return hashlib.sha256(material.encode()).hexdigest()[:32]


def verify(
    workspace_id: str,
    draft: CandidateDraft,
    events: dict[UUID, NormalizedEvent],
    provider: str,
    deterministic: bool,
) -> CoordinationCandidate:
    rejections: list[VerificationDetail] = []

    def reject(reason: VerificationReason, detail: str) -> None:
        rejections.append(VerificationDetail(reason, detail))

    source = events.get(draft.source_event_id)
    if source is None or source.workspace_id != workspace_id:
        reject(VerificationReason.SOURCE_EVENT_NOT_FOUND, str(draft.source_event_id))
    evidence_ids = {span.event_id for span in draft.evidence}
    if draft.source_event_id not in evidence_ids:
        reject(VerificationReason.SOURCE_NOT_IN_EVIDENCE, "evidence must include the source event")
    if draft.basis is EvidenceBasis.DIRECT and evidence_ids - {draft.source_event_id}:
        reject(VerificationReason.DIRECT_BASIS_USES_OTHER_EVENT, "direct basis may only quote the source event")
    source_conversation = conversation_ref(source).conversation_id if source is not None else None
    for span in draft.evidence:
        event = events.get(span.event_id)
        if event is None or event.workspace_id != workspace_id:
            reject(VerificationReason.EVIDENCE_EVENT_NOT_FOUND, str(span.event_id))
            continue
        if source_conversation is not None and conversation_ref(event).conversation_id != source_conversation:
            reject(VerificationReason.EVIDENCE_OUTSIDE_CONVERSATION, str(span.event_id))
        if event.content is None or normalize(span.quote) not in normalize(event.content):
            reject(VerificationReason.QUOTE_NOT_IN_EVENT, f"{span.event_id}: {span.quote[:80]}")

    reviews: list[VerificationDetail] = []
    if draft.basis is EvidenceBasis.INFERRED:
        reviews.append(VerificationDetail(VerificationReason.INFERRED_BASIS, "interpretation, not a direct statement"))
    if draft.uncertainty:
        reviews.append(
            VerificationDetail(VerificationReason.UNCERTAINTY_FLAGS, ",".join(flag.value for flag in draft.uncertainty))
        )
    if draft.score < REVIEW_SCORE_FLOOR:
        reviews.append(VerificationDetail(VerificationReason.LOW_SCORE, f"score {draft.score}"))

    if rejections:
        status, reasons = CandidateStatus.REJECTED, rejections
    elif reviews:
        status, reasons = CandidateStatus.NEEDS_REVIEW, reviews
    else:
        status, reasons = CandidateStatus.VERIFIED, []
    return CoordinationCandidate(
        candidate_id=candidate_id(workspace_id, draft, provider),
        workspace_id=workspace_id,
        draft=draft,
        status=status,
        reasons=tuple(reasons),
        provider=provider,
        deterministic=deterministic,
        created_at=datetime.now(timezone.utc),
    )
