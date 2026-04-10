import asyncio

from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.core.events import ProcessingStatus

from conftest import Recorder, raw_payload


async def test_consumer_processes_many_events(runtime, recorder):
    for index in range(20):
        await runtime.ingestion.ingest_raw("webhook", raw_payload(source_event_id=f"e{index}"))
    await runtime.drain()
    assert len(recorder.contexts) == 20
    statuses = {s.status for s in await runtime.store.list_events("ws-a")}
    assert statuses == {ProcessingStatus.PROCESSED}


async def test_transient_failure_is_retried_then_succeeds(runtime, recorder):
    recorder.failures_remaining["evt-1"] = 2
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    stored = await runtime.store.get("ws-a", result.event_id)
    assert stored.status is ProcessingStatus.PROCESSED
    assert stored.attempts == 3
    assert len(recorder.contexts) == 1
    assert recorder.contexts[0].attempt == 3


async def test_retry_exhaustion_moves_event_to_dead_letter(runtime, recorder):
    recorder.always_fail.add("evt-1")
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    stored = await runtime.store.get("ws-a", result.event_id)
    assert stored.status is ProcessingStatus.DEAD_LETTER
    assert stored.attempts == runtime.settings.max_attempts
    assert "permanent failure" in stored.last_error
    assert recorder.contexts == []


async def test_failing_event_does_not_block_others(runtime, recorder):
    recorder.always_fail.add("bad")
    await runtime.ingestion.ingest_raw("webhook", raw_payload(source_event_id="bad"))
    await runtime.ingestion.ingest_raw("webhook", raw_payload(source_event_id="good"))
    await runtime.drain()
    assert [c.event.source_event_id for c in recorder.contexts] == ["good"]


async def test_dead_letter_recovery_after_fix(runtime, recorder):
    recorder.always_fail.add("evt-1")
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    recorder.always_fail.clear()
    await runtime.replay.requeue_dead_letter("ws-a", result.event_id)
    await runtime.drain()
    stored = await runtime.store.get("ws-a", result.event_id)
    assert stored.status is ProcessingStatus.PROCESSED
    assert stored.attempts == 1
    assert len(recorder.contexts) == 1


async def test_requeue_rejects_event_not_in_dead_letter(runtime):
    import pytest
    from shadow_chief_of_staff.core.errors import InvalidTransition

    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    with pytest.raises(InvalidTransition):
        await runtime.replay.requeue_dead_letter("ws-a", result.event_id)


async def test_restart_recovers_pending_and_interrupted_events(settings):
    first = build_runtime(settings, Recorder())
    result = await first.ingestion.ingest_raw("webhook", raw_payload())
    claim = await first.store.claim(await first.queue.get())
    assert claim is not None
    await first.store.close()

    recorder = Recorder()
    second = build_runtime(settings, recorder)
    recovered = await second.start()
    await second.drain()
    stored = await second.store.get("ws-a", result.event_id)
    assert recovered == 1
    assert stored.status is ProcessingStatus.PROCESSED
    assert len(recorder.contexts) == 1
    await second.shutdown()


async def test_duplicate_queue_message_does_not_reprocess(runtime, recorder):
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    from shadow_chief_of_staff.core.events import QueueMessage

    await runtime.queue.put(QueueMessage(event_id=result.event_id, workspace_id="ws-a"))
    await runtime.drain()
    assert len(recorder.contexts) == 1


async def test_graceful_shutdown_finishes_in_flight_and_keeps_rest_pending(settings, recorder):
    settings = settings.model_copy(update={"worker_count": 1})
    runtime = build_runtime(settings, recorder)
    recorder.gate = asyncio.Event()
    await runtime.start()
    first = await runtime.ingestion.ingest_raw("webhook", raw_payload(source_event_id="first"))
    second = await runtime.ingestion.ingest_raw("webhook", raw_payload(source_event_id="second"))
    await asyncio.wait_for(recorder.started.wait(), 2)

    stopping = asyncio.create_task(runtime.processor.stop())
    await asyncio.sleep(0.05)
    assert not stopping.done()
    recorder.gate.set()
    await stopping

    assert not runtime.processor.running
    assert (await runtime.store.get("ws-a", first.event_id)).status is ProcessingStatus.PROCESSED
    assert (await runtime.store.get("ws-a", second.event_id)).status is ProcessingStatus.PENDING

    follow_up = Recorder()
    restarted = build_runtime(settings, follow_up)
    await runtime.store.close()
    await restarted.start()
    await restarted.drain()
    assert [c.event.source_event_id for c in follow_up.contexts] == ["second"]
    await restarted.shutdown()


async def test_shutdown_timeout_cancels_stuck_handler_and_releases_event(settings, recorder):
    settings = settings.model_copy(update={"worker_count": 1, "shutdown_timeout_seconds": 0.2})
    runtime = build_runtime(settings, recorder)
    recorder.gate = asyncio.Event()
    await runtime.start()
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await asyncio.wait_for(recorder.started.wait(), 2)
    await runtime.processor.stop()
    stored = await runtime.store.get("ws-a", result.event_id)
    assert stored.status is ProcessingStatus.PENDING
    assert stored.attempts == 0
    await runtime.store.close()


async def test_shutdown_during_backoff_leaves_event_pending(settings, recorder):
    settings = settings.model_copy(update={"worker_count": 1, "retry_base_delay_seconds": 30})
    runtime = build_runtime(settings, recorder)
    recorder.always_fail.add("evt-1")
    await runtime.start()
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    for _ in range(100):
        if (await runtime.store.get("ws-a", result.event_id)).attempts >= 1:
            break
        await asyncio.sleep(0.02)
    await runtime.processor.stop()
    stored = await runtime.store.get("ws-a", result.event_id)
    assert stored.status is ProcessingStatus.PENDING
    assert stored.attempts == 1
    await runtime.store.close()
