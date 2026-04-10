from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from shadow_chief_of_staff.core.errors import InvalidPayload
from shadow_chief_of_staff.core.events import NormalizedEvent
from shadow_chief_of_staff.integrations.webhook import WebhookAdapter

from conftest import raw_payload

adapter = WebhookAdapter()


def normalize(**overrides):
    return adapter.normalize(raw_payload(**overrides), received_at=datetime.now(timezone.utc))


def test_valid_payload_normalizes_with_provenance():
    event = normalize()
    assert event.source_platform == "webhook"
    assert event.workspace_id == "ws-a"
    assert event.provenance.raw_payload_sha256
    assert event.provenance.source_event_id_synthetic is False
    assert event.occurred_at.utcoffset() == timedelta(0)


def test_optional_fields_default():
    event = normalize()
    assert event.thread_id is None
    assert event.payload_ref is None
    assert event.attributes == {}
    assert event.sender.is_bot is False


@pytest.mark.parametrize("missing", ["workspace_id", "channel_id", "sender", "occurred_at"])
def test_required_fields_rejected_when_missing(missing):
    payload = raw_payload()
    del payload[missing]
    with pytest.raises(InvalidPayload):
        adapter.normalize(payload)


def test_naive_timestamp_rejected():
    with pytest.raises(InvalidPayload):
        normalize(occurred_at="2026-01-01T10:00:00")


def test_garbage_timestamp_rejected():
    with pytest.raises(InvalidPayload):
        normalize(occurred_at="kemarin")


def test_future_timestamp_rejected():
    with pytest.raises(InvalidPayload):
        normalize(occurred_at=(datetime.now(timezone.utc) + timedelta(hours=2)).isoformat())


def test_offset_timestamp_converted_to_utc():
    event = normalize(occurred_at="2026-01-01T10:00:00+07:00")
    assert event.occurred_at == datetime(2026, 1, 1, 3, 0, tzinfo=timezone.utc)


def test_unknown_field_rejected():
    with pytest.raises(InvalidPayload):
        normalize(surprise="x")


def test_message_without_content_or_reference_rejected():
    with pytest.raises(InvalidPayload):
        normalize(content=None)


def test_payload_reference_substitutes_content():
    assert normalize(content=None, payload_ref="s3://bucket/key").payload_ref == "s3://bucket/key"


@pytest.mark.parametrize("bad", [{"Bad Key": 1}, {"k": [1]}, {"k": {"n": 1}}])
def test_attributes_are_restricted(bad):
    with pytest.raises(InvalidPayload):
        normalize(attributes=bad)


def test_too_many_attributes_rejected():
    with pytest.raises(InvalidPayload):
        normalize(attributes={f"k{i}": i for i in range(33)})


@pytest.mark.parametrize("workspace", ["", " ", "has space", "-lead", "x" * 129])
def test_invalid_workspace_rejected(workspace):
    with pytest.raises(InvalidPayload):
        normalize(workspace_id=workspace)


def test_non_object_values_rejected():
    with pytest.raises(InvalidPayload):
        adapter.normalize(raw_payload(sender="u1"))


def test_unserializable_payload_rejected():
    with pytest.raises(InvalidPayload):
        adapter.normalize(raw_payload(attributes={"k": float("nan")}))


def test_event_model_is_frozen_and_strict():
    event = normalize()
    with pytest.raises(ValidationError):
        event.workspace_id = "other"
    with pytest.raises(ValidationError):
        NormalizedEvent.model_validate({**event.model_dump(), "unexpected": 1})


def test_missing_source_event_id_gets_deterministic_synthetic_id():
    first = normalize(source_event_id=None, occurred_at="2026-01-01T10:00:00+00:00")
    second = normalize(source_event_id=None, occurred_at="2026-01-01T10:00:00+00:00")
    other = normalize(source_event_id=None, occurred_at="2026-01-01T10:00:01+00:00")
    assert first.source_event_id.startswith("synthetic:")
    assert first.provenance.source_event_id_synthetic is True
    assert first.source_event_id == second.source_event_id
    assert first.source_event_id != other.source_event_id


def test_synthetic_flag_must_match_id():
    event = normalize()
    data = event.model_dump()
    data["provenance"]["source_event_id_synthetic"] = True
    with pytest.raises(ValidationError):
        NormalizedEvent.model_validate(data)
