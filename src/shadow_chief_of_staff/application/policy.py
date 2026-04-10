from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from shadow_chief_of_staff.application.actions import ActionRegistry
from shadow_chief_of_staff.core.decisions import (
    ActionImpact,
    PolicyCode,
    PolicyEvaluation,
    PolicyFinding,
    PolicyOutcome,
)
from shadow_chief_of_staff.core.intelligence import (
    CandidateStatus,
    CoordinationCandidate,
    EvidenceBasis,
    Severity,
    UncertaintyFlag,
)


class PolicyConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    auto_action_types: tuple[str, ...] = ()
    calibrated_providers: tuple[str, ...] = ()
    min_auto_score: float = Field(default=0.9, ge=0.0, le=1.0)


class PolicyEngine:
    def __init__(self, config: PolicyConfig, actions: ActionRegistry) -> None:
        self._config = config
        self._actions = actions

    def evaluate(self, candidate: CoordinationCandidate, action_type: str) -> PolicyEvaluation:
        draft = candidate.draft
        findings: list[PolicyFinding] = []

        def add(code: PolicyCode, detail: str) -> None:
            findings.append(PolicyFinding(code, detail))

        calibrated = candidate.provider in self._config.calibrated_providers
        spec = self._actions.spec(action_type)

        def result(outcome: PolicyOutcome) -> PolicyEvaluation:
            return PolicyEvaluation(
                outcome=outcome,
                findings=tuple(findings),
                extraction_score=draft.score,
                score_calibrated=calibrated,
                evidence_status=candidate.status,
                action_type=action_type,
            )

        if candidate.status is CandidateStatus.REJECTED:
            add(PolicyCode.CANDIDATE_REJECTED, ",".join(reason.reason.value for reason in candidate.reasons))
        if spec is None:
            add(PolicyCode.ACTION_NOT_ALLOWLISTED, action_type)
        if findings:
            return result(PolicyOutcome.BLOCKED)

        if candidate.status is CandidateStatus.NEEDS_REVIEW:
            add(PolicyCode.NEEDS_REVIEW_STATUS, ",".join(reason.reason.value for reason in candidate.reasons))
        if draft.basis is EvidenceBasis.INFERRED:
            add(PolicyCode.INFERRED_BASIS, "interpretation, not a direct statement")
        if UncertaintyFlag.CONFLICTING_EVIDENCE in draft.uncertainty:
            add(PolicyCode.CONFLICTING_EVIDENCE, "evidence conflicts")
        others = [flag.value for flag in draft.uncertainty if flag is not UncertaintyFlag.CONFLICTING_EVIDENCE]
        if others:
            add(PolicyCode.UNCERTAINTY, ",".join(others))
        if draft.severity is Severity.HIGH:
            add(PolicyCode.HIGH_SEVERITY, "high severity risk")
        assert spec is not None
        if spec.impact is not ActionImpact.LOW:
            add(PolicyCode.HIGH_IMPACT, spec.impact.value)
        if spec.external:
            add(PolicyCode.EXTERNAL_ACTION, action_type)
        if not spec.reversible:
            add(PolicyCode.IRREVERSIBLE_ACTION, action_type)
        if action_type not in self._config.auto_action_types:
            add(PolicyCode.NOT_AUTO_ALLOWED, action_type)
        if not calibrated:
            add(PolicyCode.UNCALIBRATED_SCORE, f"provider {candidate.provider} has no calibrated scores")
        elif draft.score < self._config.min_auto_score:
            add(PolicyCode.BELOW_THRESHOLD, f"{draft.score} < {self._config.min_auto_score}")
        return result(PolicyOutcome.REQUIRES_REVIEW if findings else PolicyOutcome.AUTO_ELIGIBLE)
