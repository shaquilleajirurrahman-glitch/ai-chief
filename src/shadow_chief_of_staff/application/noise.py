from __future__ import annotations

import re

from shadow_chief_of_staff.application.extraction import has_actionable_cue
from shadow_chief_of_staff.core.context import ATTRIBUTE_RELATIONS
from shadow_chief_of_staff.core.events import EventType, NormalizedEvent
from shadow_chief_of_staff.core.intelligence import FilterResult, FilterVerdict, NoiseReason

ACKNOWLEDGEMENTS = frozenset(
    {"ok", "oke", "okay", "sip", "thanks", "thank you", "thx", "makasih", "terima kasih", "noted", "mantap", "sama sama"}
)
MIN_ALNUM = 3


def normalize(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip().casefold()


def _bare(text: str) -> str:
    return re.sub(r"[^\w\s]", "", normalize(text)).strip()


def classify(event: NormalizedEvent, preceding: tuple[NormalizedEvent, ...]) -> FilterResult:
    relevant = FilterResult(FilterVerdict.RELEVANT)
    if event.event_type is EventType.MESSAGE_DELETED:
        return FilterResult(FilterVerdict.FILTERED, NoiseReason.MESSAGE_DELETED, "deleted messages carry no content")
    if event.event_type is EventType.REACTION_ADDED:
        return FilterResult(FilterVerdict.FILTERED, NoiseReason.REACTION_EVENT, "reactions are not analysed")
    if event.content is None:
        return FilterResult(
            FilterVerdict.FILTERED,
            NoiseReason.NO_INLINE_CONTENT,
            "content lives behind payload_ref; not judged irrelevant, only unreadable here",
        )
    text = event.content
    if not text.strip():
        return FilterResult(FilterVerdict.FILTERED, NoiseReason.EMPTY_CONTENT, "whitespace only")
    normalized = normalize(text)
    for earlier in reversed(preceding):
        if earlier.sender.id == event.sender.id and earlier.content and normalize(earlier.content) == normalized:
            return FilterResult(
                FilterVerdict.FILTERED,
                NoiseReason.DUPLICATE_CONTENT,
                "identical content from the same sender earlier in the conversation",
                earlier.event_id,
            )
    if has_actionable_cue(text):
        return relevant
    if any(attribute in event.attributes for attribute in ATTRIBUTE_RELATIONS):
        return relevant
    if _bare(text) in ACKNOWLEDGEMENTS:
        return FilterResult(FilterVerdict.FILTERED, NoiseReason.ACKNOWLEDGEMENT_ONLY, "bare acknowledgement")
    if sum(char.isalnum() for char in text) < MIN_ALNUM:
        return FilterResult(FilterVerdict.FILTERED, NoiseReason.LOW_INFORMATION, "fewer than 3 alphanumeric characters")
    return relevant
