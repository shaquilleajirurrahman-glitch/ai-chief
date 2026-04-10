from uuid import uuid4

import pytest
from hypothesis import HealthCheck, given, settings as hsettings, strategies as st

from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.errors import EventNotFound, InvalidPayload, UnknownAdapter
from shadow_chief_of_staff.core.events import ProcessingStatus

from conftest import Recorder, raw_payload


async def test_ingest_persists_and_processes(runtime, recorder):
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    assert result.created is True
    stored = await runtime.store.get("ws-a", result.event_id)
    assert stored.status is ProcessingStatus.PROCESSED
    assert stored.attempts == 1
    assert stored.event.source_event_id == "evt-1"
    assert stored.event.provenance.raw_payload_sha256
    assert [c.event.event_id for c in recorder.contexts] == [result.event_id]


async def test_duplicate_delivery_creates_one_record_and_one_effect(runtime, recorder):
    first = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    second = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    assert second.created is False
    assert second.event_id == first.event_id
    assert len(await runtime.store.list_events("ws-a")) == 1
    assert len(recorder.contexts) == 1


async def test_duplicate_after_processing_has_no_new_effect(runtime, recorder):
    await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    again = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    assert again.created is False
    assert again.status is ProcessingStatus.PROCESSED
    assert len(recorder.contexts) == 1


async def test_duplicate_with_different_payload_flags_conflict_and_keeps_original(runtime):
    first = await runtime.ingestion.ingest_raw("webhook", raw_payload(content="asli"))
    second = await runtime.ingestion.ingest_raw("webhook", raw_payload(content="diubah"))
    assert second.created is False
    assert second.payload_conflict is True
    stored = await runtime.store.get("ws-a", first.event_id)
    assert stored.event.content == "asli"


async def test_same_source_id_in_different_workspaces_are_distinct(runtime, recorder):
    one = await runtime.ingestion.ingest_raw("webhook", raw_payload(workspace_id="ws-a"))
    two = await runtime.ingestion.ingest_raw("webhook", raw_payload(workspace_id="ws-b"))
    await runtime.drain()
    assert one.created and two.created
    assert one.event_id != two.event_id
    assert len(recorder.contexts) == 2


async def test_missing_source_id_duplicates_collapse_via_synthetic_id(runtime, recorder):
    payload = raw_payload(source_event_id=None, occurred_at="2026-01-01T10:00:00+00:00")
    first = await runtime.ingestion.ingest_raw("webhook", payload)
    second = await runtime.ingestion.ingest_raw("webhook", payload)
    await runtime.drain()
    assert first.created and not second.created
    assert len(recorder.contexts) == 1
    assert recorder.contexts[0].event.provenance.source_event_id_synthetic is True


async def test_unknown_adapter_and_invalid_payload_do_not_persist(runtime):
    with pytest.raises(UnknownAdapter):
        await runtime.ingestion.ingest_raw("slack", raw_payload())
    with pytest.raises(InvalidPayload):
        await runtime.ingestion.ingest_raw("webhook", raw_payload(occurred_at="bukan waktu"))
    assert await runtime.store.list_events("ws-a") == []


async def test_get_unknown_event_raises(runtime):
    with pytest.raises(EventNotFound):
        await runtime.store.get("ws-a", uuid4())


async def test_events_survive_restart_with_identity_intact(settings, recorder):
    first = build_runtime(settings, recorder)
    result = await first.ingestion.ingest_raw("webhook", raw_payload())
    await first.shutdown()
    second = build_runtime(settings, Recorder())
    stored = await second.store.get("ws-a", result.event_id)
    assert stored.event.source_event_id == "evt-1"
    assert stored.status is ProcessingStatus.PENDING
    await second.shutdown()


@hsettings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(deliveries=st.lists(st.integers(min_value=0, max_value=4), min_size=1, max_size=15))
async def test_idempotency_invariant_under_arbitrary_redelivery(tmp_path_factory, deliveries):
    settings = Settings(
        database_path=str(tmp_path_factory.mktemp("prop") / "p.db"), retry_base_delay_seconds=0, worker_count=2
    )
    recorder = Recorder()
    runtime = build_runtime(settings, recorder)
    await runtime.start()
    try:
        for source in deliveries:
            await runtime.ingestion.ingest_raw("webhook", raw_payload(source_event_id=f"e{source}"))
        await runtime.drain()
        distinct = set(deliveries)
        stored = await runtime.store.list_events("ws-a")
        assert len(stored) == len(distinct)
        assert sorted(c.event.source_event_id for c in recorder.contexts) == sorted(f"e{d}" for d in distinct)
        assert all(s.status is ProcessingStatus.PROCESSED for s in stored)
    finally:
        await runtime.shutdown()
