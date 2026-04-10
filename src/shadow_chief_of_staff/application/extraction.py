from __future__ import annotations

import re
from typing import Any

from shadow_chief_of_staff.core.intelligence import (
    CandidateKind,
    Complexity,
    EvidenceBasis,
    ExtractionRequest,
    Severity,
    TaskType,
    UncertaintyFlag,
)
from shadow_chief_of_staff.core.context import RelationType

TASK_CUE = re.compile(
    r"\b(tolong|mohon|harap|please|pls|perlu|harus|need to|needs to|must|todo|to-do|action item)\b", re.I
)
COMMITMENT_CUE = re.compile(
    r"\b(saya akan|aku akan|akan saya|saya kerjakan|saya ambil|saya handle|i will|i'll|i can take|i'll handle)\b",
    re.I,
)
ACK_COMMITMENT_CUE = re.compile(r"^\s*(siap|oke|ok|okay|sip|noted|baik|sure|will do|on it)\b[\s,.!]*$", re.I)
RISK_CUE = re.compile(
    r"\b(risiko|risk|blocker|blocked|terblokir|terhambat|kendala|terlambat|delay|delayed|tidak sempat|at risk|khawatir)\b",
    re.I,
)
HIGH_SEVERITY_CUE = re.compile(r"\b(blocker|blocked|terblokir|critical|urgent|kritis)\b", re.I)
MEDIUM_SEVERITY_CUE = re.compile(r"\b(delay|delayed|terlambat|risiko|risk|terhambat|at risk)\b", re.I)
DECISION_CUE = re.compile(
    r"\b(diputuskan|kita putuskan|disepakati|sepakat|we decided|decided|agreed|keputusan|let's go with|kita pakai|approved)\b",
    re.I,
)
HEDGE_CUE = re.compile(r"\b(mungkin|sepertinya|kayaknya|maybe|perhaps|might|i think)\b", re.I)
NEGATION_CUE = re.compile(r"\b(tidak jadi|batal|dibatalkan|cancel|cancelled|never mind|abaikan)\b", re.I)
DEADLINE = re.compile(
    r"\b(hari ini|besok|lusa|minggu depan|akhir minggu|today|tomorrow|next week|eod|end of day|"
    r"senin|selasa|rabu|kamis|jumat|sabtu|minggu|monday|tuesday|wednesday|thursday|friday|saturday|sunday|"
    r"\d{1,2}[/-]\d{1,2}(?:[/-]\d{2,4})?|(?:by|sebelum|paling lambat)\s+\w+)\b",
    re.I,
)
MENTION = re.compile(r"@([\w.-]+)")
SENTENCE_SPLIT = re.compile(r"(?<=[.!?])\s+|\n+")

ALL_CUES = (TASK_CUE, COMMITMENT_CUE, RISK_CUE, DECISION_CUE)


def sentences(text: str) -> list[str]:
    return [part.strip() for part in SENTENCE_SPLIT.split(text) if part.strip()]


def has_actionable_cue(text: str) -> bool:
    return any(cue.search(text) for cue in ALL_CUES) or "?" in text


def complexity_of(request: ExtractionRequest) -> Complexity:
    length = len(request.event.content or "")
    if length > 1500 or len(request.preceding) > 15:
        return Complexity.HIGH
    if length > 280 or request.related:
        return Complexity.MEDIUM
    return Complexity.LOW


class RuleBasedExtractor:
    name = "rule_based"
    deterministic = True
    task_types = frozenset({TaskType.EXTRACTION})
    max_complexity = Complexity.HIGH

    async def available(self) -> bool:
        return True

    async def extract(self, request: ExtractionRequest) -> list[dict[str, Any]]:
        event = request.event
        text = event.content or ""
        drafts: list[dict[str, Any]] = []
        negated = bool(NEGATION_CUE.search(text))

        def draft(kind: CandidateKind, sentence: str, score: float, **extra: Any) -> dict[str, Any]:
            flags = list(extra.pop("uncertainty", []))
            if HEDGE_CUE.search(sentence):
                flags.append(UncertaintyFlag.HEDGED_LANGUAGE)
            if negated:
                flags.append(UncertaintyFlag.CONFLICTING_EVIDENCE)
            return {
                "kind": kind,
                "summary": sentence,
                "source_event_id": event.event_id,
                "evidence": extra.pop("evidence", [{"event_id": event.event_id, "quote": sentence}]),
                "basis": extra.pop("basis", EvidenceBasis.DIRECT),
                "score": score,
                "uncertainty": sorted(set(flags)),
                **extra,
            }

        for sentence in sentences(text):
            deadlines = {match.group(0).lower() for match in DEADLINE.finditer(sentence)}
            due = next(iter(deadlines)) if len(deadlines) == 1 else (sentence if deadlines else None)
            deadline_flags = (
                [UncertaintyFlag.AMBIGUOUS_DEADLINE]
                if len(deadlines) > 1
                else ([] if deadlines else [UncertaintyFlag.MISSING_DEADLINE])
            )
            if len(deadlines) > 1:
                due = None
            if COMMITMENT_CUE.search(sentence):
                drafts.append(
                    draft(CandidateKind.COMMITMENT, sentence, 0.7, owner=event.sender.id, due_text=due,
                          uncertainty=deadline_flags)
                )
            elif TASK_CUE.search(sentence):
                mention = MENTION.search(sentence)
                owner_flags = [] if mention else [UncertaintyFlag.MISSING_OWNER]
                drafts.append(
                    draft(CandidateKind.TASK, sentence, 0.6, owner=mention.group(1) if mention else None,
                          due_text=due, uncertainty=owner_flags + deadline_flags)
                )
            if RISK_CUE.search(sentence):
                severity = (
                    Severity.HIGH if HIGH_SEVERITY_CUE.search(sentence)
                    else Severity.MEDIUM if MEDIUM_SEVERITY_CUE.search(sentence) else None
                )
                drafts.append(draft(CandidateKind.RISK, sentence, 0.6, severity=severity))
            if DECISION_CUE.search(sentence):
                drafts.append(draft(CandidateKind.DECISION, sentence, 0.65))
            if sentence.endswith("?") and len(sentence) >= 10:
                drafts.append(draft(CandidateKind.FOLLOW_UP_QUESTION, sentence, 0.55))

        if not drafts and ACK_COMMITMENT_CUE.match(text):
            drafts.extend(self._acknowledged_task(request))
        return drafts

    def _acknowledged_task(self, request: ExtractionRequest) -> list[dict[str, Any]]:
        event = request.event
        target_source = event.attributes.get(RelationType.REPLY_TO.value)
        target = next((e for e in request.related.values() if e.source_event_id == target_source), None)
        if target is None or not target.content or not TASK_CUE.search(target.content):
            return []
        task_sentence = next((s for s in sentences(target.content) if TASK_CUE.search(s)), None)
        if task_sentence is None:
            return []
        return [
            {
                "kind": CandidateKind.COMMITMENT,
                "summary": task_sentence,
                "source_event_id": event.event_id,
                "evidence": [
                    {"event_id": event.event_id, "quote": (event.content or "").strip()},
                    {"event_id": target.event_id, "quote": task_sentence},
                ],
                "basis": EvidenceBasis.INFERRED,
                "score": 0.5,
                "owner": event.sender.id,
                "uncertainty": [UncertaintyFlag.INTERPRETATION_REQUIRED],
            }
        ]
