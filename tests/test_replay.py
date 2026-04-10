import pytest

from shadow_chief_of_staff.core.errors import EventNotFound, InvalidTransition
from shadow_chief_of_staff.core.events import ProcessingStatus

from conftest import raw_payload


async def test_replay_reprocesses_without_duplicating_records(runtime, recorder):
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    run = await runtime.replay.replay_event("ws-a", result.event_id)
    await runtime.drain()
    assert len(await runtime.store.list_events("ws-a")) == 1
    assert len(recorder.contexts) == 2
    original, replayed = recorder.contexts
    assert original.replay_id is None and replayed.replay_id == run.replay_id
    assert replayed.event.event_id == result.event_id
    assert original.idempotency_key != replayed.idempotency_key
    assert replayed.is_replay


async def test_replay_does_not_change_original_status_or_attempts(runtime):
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    before = await runtime.store.get("ws-a", result.event_id)
    await runtime.replay.replay_event("ws-a", result.event_id)
    await runtime.drain()
    after = await runtime.store.get("ws-a", result.event_id)
    assert (after.status, after.attempts) == (before.status, before.attempts)


async def test_each_replay_has_distinct_identity_and_tracked_status(runtime):
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    one = await runtime.replay.replay_event("ws-a", result.event_id)
    two = await runtime.replay.replay_event("ws-a", result.event_id)
    await runtime.drain()
    assert one.replay_id != two.replay_id
    assert (await runtime.store.get_replay("ws-a", one.replay_id)).status is ProcessingStatus.PROCESSED
    assert (await runtime.store.get_replay("ws-a", two.replay_id)).status is ProcessingStatus.PROCESSED


async def test_replay_failure_dead_letters_run_not_original(runtime, recorder):
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    await runtime.drain()
    recorder.always_fail.add("evt-1")
    run = await runtime.replay.replay_event("ws-a", result.event_id)
    await runtime.drain()
    assert (await runtime.store.get_replay("ws-a", run.replay_id)).status is ProcessingStatus.DEAD_LETTER
    assert (await runtime.store.get("ws-a", result.event_id)).status is ProcessingStatus.PROCESSED


async def test_replay_unfinished_event_is_rejected(runtime, recorder):
    from shadow_chief_of_staff.application.runtime import build_runtime

    await runtime.processor.stop()
    result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
    with pytest.raises(InvalidTransition):
        await runtime.replay.replay_event("ws-a", result.event_id)


async def test_replay_unknown_event_rejected(runtime):
    from uuid import uuid4

    with pytest.raises(EventNotFound):
        await runtime.replay.replay_event("ws-a", uuid4())


async def test_replay_many_selects_by_filter(runtime, recorder):
    for source, channel in [("a", "x"), ("b", "x"), ("c", "y")]:
        await runtime.ingestion.ingest_raw("webhook", raw_payload(source_event_id=source, channel_id=channel))
    await runtime.drain()
    runs = await runtime.replay.replay_many("ws-a", channel_id="x")
    await runtime.drain()
    assert len(runs) == 2
    assert sum(1 for c in recorder.contexts if c.is_replay) == 2


async def test_pending_replay_is_recovered_after_restart(settings, recorder):
    from shadow_chief_of_staff.application.runtime import build_runtime
    from conftest import Recorder

    first = build_runtime(settings, recorder)
    await first.start()
    result = await first.ingestion.ingest_raw("webhook", raw_payload())
    await first.drain()
    await first.processor.stop()
    run = await first.store.create_replay("ws-a", result.event_id)
    await first.store.close()

    second_recorder = Recorder()
    second = build_runtime(settings, second_recorder)
    await second.start()
    await second.drain()
    assert (await second.store.get_replay("ws-a", run.replay_id)).status is ProcessingStatus.PROCESSED
    assert [c.replay_id for c in second_recorder.contexts] == [run.replay_id]
    await second.shutdown()
