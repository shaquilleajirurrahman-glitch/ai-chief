import pytest

from shadow_chief_of_staff.core.errors import EventNotFound
from shadow_chief_of_staff.core.events import ProcessingStatus

from conftest import raw_payload


async def test_queries_never_cross_workspaces(runtime):
    a = await runtime.ingestion.ingest_raw("webhook", raw_payload(workspace_id="ws-a", source_event_id="a1"))
    b = await runtime.ingestion.ingest_raw("webhook", raw_payload(workspace_id="ws-b", source_event_id="b1"))
    await runtime.drain()
    assert [s.event.event_id for s in await runtime.store.list_events("ws-a")] == [a.event_id]
    assert [s.event.event_id for s in await runtime.store.list_events("ws-b")] == [b.event_id]
    assert await runtime.store.list_events("ws-c") == []


async def test_get_with_wrong_workspace_is_not_found(runtime):
    a = await runtime.ingestion.ingest_raw("webhook", raw_payload(workspace_id="ws-a"))
    with pytest.raises(EventNotFound):
        await runtime.store.get("ws-b", a.event_id)


async def test_replay_with_wrong_workspace_is_rejected(runtime):
    a = await runtime.ingestion.ingest_raw("webhook", raw_payload(workspace_id="ws-a"))
    await runtime.drain()
    with pytest.raises(EventNotFound):
        await runtime.replay.replay_event("ws-b", a.event_id)


async def test_status_and_channel_filters_stay_inside_workspace(runtime):
    await runtime.ingestion.ingest_raw("webhook", raw_payload(workspace_id="ws-a", source_event_id="a1", channel_id="x"))
    await runtime.ingestion.ingest_raw("webhook", raw_payload(workspace_id="ws-b", source_event_id="b1", channel_id="x"))
    await runtime.drain()
    only_a = await runtime.store.list_events("ws-a", status=ProcessingStatus.PROCESSED, channel_id="x")
    assert [s.event.workspace_id for s in only_a] == ["ws-a"]
