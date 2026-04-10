from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from hypothesis import HealthCheck, given, settings as hsettings, strategies as st

from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.core.context import ConversationKind, RelationType
from shadow_chief_of_staff.core.errors import EventNotFound
from shadow_chief_of_staff.infrastructure.sqlite_context_store import SqliteContextStore
from shadow_chief_of_staff.integrations.webhook import WebhookAdapter

from conftest import Recorder, raw_payload

BASE = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)


def at(minutes: float) -> str:
    return (BASE + timedelta(minutes=minutes)).isoformat()


def message(source_id: str, minutes: float, **overrides):
    return raw_payload(source_event_id=source_id, occurred_at=at(minutes), **overrides)


@pytest.fixture
async def ctx(settings):
    runtime = build_runtime(settings)
    await runtime.start()
    yield runtime
    await runtime.shutdown()


async def feed(runtime, *payloads):
    results = []
    for payload in payloads:
        results.append(await runtime.ingestion.ingest_raw("webhook", payload))
    await runtime.drain()
    return results


async def source_order(runtime, workspace, conversation_id):
    context = await runtime.context.get_conversation(workspace, conversation_id)
    return [entry.event.source_event_id for entry in context.entries]


async def only_conversation(runtime, workspace="ws-a"):
    conversations = await runtime.context.list_conversations(workspace)
    assert len(conversations) == 1
    return conversations[0]


async def test_events_in_same_thread_are_grouped_and_ordered(ctx):
    await feed(ctx, *[message(f"m{i}", i, thread_id="t1") for i in range(4)])
    conversation = await only_conversation(ctx)
    assert conversation.kind is ConversationKind.THREAD
    assert conversation.event_count == 4
    assert await source_order(ctx, "ws-a", conversation.conversation_id) == ["m0", "m1", "m2", "m3"]


async def test_different_threads_and_channels_are_separate_conversations(ctx):
    await feed(
        ctx,
        message("a", 0, thread_id="t1"),
        message("b", 1, thread_id="t2"),
        message("c", 2, thread_id="t1", channel_id="other"),
    )
    assert len(await ctx.context.list_conversations("ws-a")) == 3
    assert len(await ctx.context.list_conversations("ws-a", channel_id="other")) == 1


async def test_out_of_order_arrival_is_reconstructed_chronologically(ctx):
    await feed(ctx, message("m3", 3, thread_id="t"), message("m1", 1, thread_id="t"), message("m2", 2, thread_id="t"))
    conversation = await only_conversation(ctx)
    assert await source_order(ctx, "ws-a", conversation.conversation_id) == ["m1", "m2", "m3"]


async def test_late_arriving_event_slots_into_place_and_extends_bounds(ctx):
    await feed(ctx, message("m2", 20, thread_id="t"), message("m3", 30, thread_id="t"))
    before = await only_conversation(ctx)
    [late] = await feed(ctx, message("m1", 5, thread_id="t"))
    after = await only_conversation(ctx)
    assert await source_order(ctx, "ws-a", after.conversation_id) == ["m1", "m2", "m3"]
    assert after.first_occurred_at == BASE + timedelta(minutes=5) < before.first_occurred_at
    assert after.event_count == 3
    context = await ctx.context.get_conversation("ws-a", after.conversation_id)
    first = context.entries[0]
    assert first.event.event_id == late.event_id
    assert first.event.received_at > first.event.occurred_at
    assert first.ingestion_lag_seconds > 0


async def test_ties_are_broken_deterministically(ctx):
    await feed(ctx, message("b", 1, thread_id="t"), message("a", 1, thread_id="t"), message("c", 1, thread_id="t"))
    conversation = await only_conversation(ctx)
    assert await source_order(ctx, "ws-a", conversation.conversation_id) == ["a", "b", "c"]


async def test_mixed_timezones_order_by_absolute_time(ctx):
    plus7 = raw_payload(source_event_id="local", occurred_at="2026-01-01T17:02:00+07:00", thread_id="t")
    utc = message("utc", 5, thread_id="t")
    await feed(ctx, utc, plus7)
    conversation = await only_conversation(ctx)
    assert await source_order(ctx, "ws-a", conversation.conversation_id) == ["local", "utc"]
    context = await ctx.context.get_conversation("ws-a", conversation.conversation_id)
    assert all(entry.event.occurred_at.utcoffset() == timedelta(0) for entry in context.entries)


async def test_missing_thread_id_falls_back_to_channel_without_inventing_links(ctx):
    await feed(ctx, message("t1", 1, thread_id="thread"), message("c1", 2), message("c2", 3))
    kinds = {c.kind: c for c in await ctx.context.list_conversations("ws-a")}
    assert set(kinds) == {ConversationKind.THREAD, ConversationKind.CHANNEL}
    assert kinds[ConversationKind.CHANNEL].event_count == 2
    assert kinds[ConversationKind.THREAD].event_count == 1
    for conversation in kinds.values():
        context = await ctx.context.get_conversation("ws-a", conversation.conversation_id)
        assert all(entry.relations == () for entry in context.entries)


async def test_reply_relation_is_resolved_when_target_is_known(ctx):
    [root, reply] = await feed(ctx, message("root", 1, thread_id="t"), message("r1", 2, thread_id="t", attributes={"reply_to": "root"}))
    window = await ctx.context.around("ws-a", reply.event_id)
    by_id = {entry.event.event_id: entry for entry in window.entries}
    [relation] = by_id[reply.event_id].relations
    assert relation.relation_type is RelationType.REPLY_TO
    assert relation.target_event_id == root.event_id
    assert by_id[root.event_id].relations == (relation,)


async def test_relation_to_late_target_is_resolved_on_arrival(ctx):
    [reply] = await feed(ctx, message("r1", 2, thread_id="t", attributes={"reply_to": "root"}))
    window = await ctx.context.around("ws-a", reply.event_id)
    assert window.entries[0].relations[0].target_event_id is None
    [root] = await feed(ctx, message("root", 1, thread_id="t"))
    window = await ctx.context.around("ws-a", reply.event_id)
    assert [e.event.source_event_id for e in window.entries] == ["root", "r1"]
    assert window.entries[1].relations[0].target_event_id == root.event_id


async def test_relation_does_not_cross_workspaces(ctx):
    await feed(ctx, message("root", 1, workspace_id="ws-b", thread_id="t"))
    [reply] = await feed(ctx, message("r1", 2, thread_id="t", attributes={"reply_to": "root"}))
    window = await ctx.context.around("ws-a", reply.event_id)
    assert window.entries[0].relations[0].target_event_id is None


async def test_self_reference_is_ignored(ctx):
    [event] = await feed(ctx, message("x", 1, thread_id="t", attributes={"reply_to": "x"}))
    window = await ctx.context.around("ws-a", event.event_id)
    assert window.entries[0].relations == ()


async def test_around_returns_neighbours_in_order(ctx):
    results = await feed(ctx, *[message(f"m{i}", i, thread_id="t") for i in range(10)])
    window = await ctx.context.around("ws-a", results[5].event_id, before=2, after=3)
    assert [e.event.source_event_id for e in window.entries] == ["m3", "m4", "m5", "m6", "m7", "m8"]
    assert window.anchor_event_id == results[5].event_id


async def test_around_at_conversation_edges(ctx):
    results = await feed(ctx, *[message(f"m{i}", i, thread_id="t") for i in range(3)])
    first = await ctx.context.around("ws-a", results[0].event_id, before=5, after=1)
    last = await ctx.context.around("ws-a", results[2].event_id, before=1, after=5)
    assert [e.event.source_event_id for e in first.entries] == ["m0", "m1"]
    assert [e.event.source_event_id for e in last.entries] == ["m1", "m2"]


async def test_around_never_leaves_the_conversation(ctx):
    results = await feed(ctx, message("a", 1, thread_id="t1"), message("b", 2, thread_id="t2"), message("c", 3, thread_id="t1"))
    window = await ctx.context.around("ws-a", results[0].event_id, before=5, after=5)
    assert [e.event.source_event_id for e in window.entries] == ["a", "c"]


async def test_around_time_uses_occurrence_time_window(ctx):
    results = await feed(ctx, *[message(f"m{i}", i * 10, thread_id="t") for i in range(6)])
    window = await ctx.context.around_time(
        "ws-a", results[3].event_id, before=timedelta(minutes=10), after=timedelta(minutes=10)
    )
    assert [e.event.source_event_id for e in window.entries] == ["m2", "m3", "m4"]


async def test_window_and_recent(ctx):
    await feed(ctx, *[message(f"m{i}", i, thread_id="t") for i in range(8)])
    conversation = await only_conversation(ctx)
    window = await ctx.context.window("ws-a", conversation.conversation_id, BASE + timedelta(minutes=2), BASE + timedelta(minutes=4))
    assert [e.event.source_event_id for e in window] == ["m2", "m3", "m4"]
    recent = await ctx.context.recent("ws-a", conversation.conversation_id, limit=3)
    assert [e.event.source_event_id for e in recent] == ["m5", "m6", "m7"]
    since = await ctx.context.recent("ws-a", conversation.conversation_id, limit=10, since=BASE + timedelta(minutes=6))
    assert [e.event.source_event_id for e in since] == ["m6", "m7"]


async def test_workspace_isolation_for_every_query(ctx):
    [a] = await feed(ctx, message("m1", 1, thread_id="t"))
    [b] = await feed(ctx, message("m1", 1, thread_id="t", workspace_id="ws-b"))
    conversation_a = await only_conversation(ctx, "ws-a")
    conversation_b = await only_conversation(ctx, "ws-b")
    assert conversation_a.conversation_id != conversation_b.conversation_id
    with pytest.raises(EventNotFound):
        await ctx.context.get_conversation("ws-b", conversation_a.conversation_id)
    with pytest.raises(EventNotFound):
        await ctx.context.around("ws-b", a.event_id)
    with pytest.raises(EventNotFound):
        await ctx.context.recent("ws-b", conversation_a.conversation_id)
    with pytest.raises(EventNotFound):
        await ctx.context.conversation_of("ws-a", b.event_id)
    assert await ctx.context.list_conversations("ws-c") == []


async def test_indexing_is_idempotent_and_leaves_events_untouched(ctx):
    [result] = await feed(ctx, message("m1", 1, thread_id="t", attributes={"reply_to": "root"}))
    stored = await ctx.store.get("ws-a", result.event_id)
    assert await ctx.context.index(stored.event) is False
    assert await ctx.context.index(stored.event) is False
    conversation = await only_conversation(ctx)
    assert conversation.event_count == 1
    assert (await ctx.store.get("ws-a", result.event_id)).event == stored.event
    relations = await ctx.context_store.relations_for("ws-a", [result.event_id])
    assert len(relations) == 1


async def test_duplicate_delivery_does_not_duplicate_context(ctx):
    await feed(ctx, message("m1", 1, thread_id="t"), message("m1", 1, thread_id="t"))
    assert (await only_conversation(ctx)).event_count == 1


async def test_replay_does_not_duplicate_context(ctx):
    [root, reply] = await feed(ctx, message("root", 1, thread_id="t"), message("r", 2, thread_id="t", attributes={"reply_to": "root"}))
    before = await ctx.context.around("ws-a", reply.event_id)
    await ctx.replay.replay_many("ws-a")
    await ctx.drain()
    after = await ctx.context.around("ws-a", reply.event_id)
    assert (await only_conversation(ctx)).event_count == 2
    assert after == before


async def test_sync_recovers_context_after_restart_and_is_incremental(settings):
    first = build_runtime(settings, Recorder())
    await first.start()
    await feed(first, message("m2", 2, thread_id="t"), message("m1", 1, thread_id="t"))
    assert await first.context.list_conversations("ws-a") == []
    await first.shutdown()

    second = build_runtime(settings)
    await second.start()
    assert await second.context.sync("ws-a") == 2
    assert await second.context.sync("ws-a") == 0
    conversation = await only_conversation(second)
    assert await source_order(second, "ws-a", conversation.conversation_id) == ["m1", "m2"]
    await feed(second, message("m3", 3, thread_id="t"))
    assert await second.context.sync("ws-a") == 0
    await second.shutdown()

    third = build_runtime(settings)
    conversation = await only_conversation(third)
    assert conversation.event_count == 3
    assert await third.context.rebuild("ws-a") == 0
    assert await source_order(third, "ws-a", conversation.conversation_id) == ["m1", "m2", "m3"]
    await third.shutdown()


async def test_sync_picks_up_events_missed_by_the_handler(settings):
    runtime = build_runtime(settings, Recorder())
    await runtime.start()
    await feed(runtime, message("m1", 1, thread_id="t"))
    assert await runtime.context.sync("ws-a") == 1
    await feed(runtime, message("m2", 2, thread_id="t"), message("m0", 0, thread_id="t"))
    assert await runtime.context.sync("ws-a") == 2
    conversation = await only_conversation(runtime)
    assert await source_order(runtime, "ws-a", conversation.conversation_id) == ["m0", "m1", "m2"]
    await runtime.shutdown()


async def test_sync_is_scoped_to_one_workspace(settings):
    runtime = build_runtime(settings, Recorder())
    await runtime.start()
    await feed(runtime, message("a", 1, thread_id="t"), message("b", 1, thread_id="t", workspace_id="ws-b"))
    assert await runtime.context.sync("ws-a") == 1
    assert await runtime.context.list_conversations("ws-b") == []
    await runtime.shutdown()


async def test_context_ids_are_deterministic_across_databases(tmp_path):
    adapter = WebhookAdapter()
    events = [adapter.normalize(message(f"m{i}", i, thread_id="t")) for i in range(3)]
    ids = []
    for index, order in enumerate([events, list(reversed(events))]):
        store = SqliteContextStore(str(tmp_path / f"c{index}.db"))
        for event in order:
            await store.index_event(event)
        [summary] = await store.list_conversations("ws-a")
        entries = await store.entries("ws-a", summary.conversation_id)
        ids.append((summary.conversation_id, [e.source_event_id for e in entries]))
        await store.close()
    assert ids[0] == ids[1]


@hsettings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(minutes=st.lists(st.integers(min_value=0, max_value=50), min_size=1, max_size=12, unique=True), data=st.data())
async def test_arrival_order_never_changes_reconstruction(tmp_path_factory, minutes, data):
    adapter = WebhookAdapter()
    events = [adapter.normalize(message(f"m{m:03d}", m, thread_id="t")) for m in minutes]
    shuffled = data.draw(st.permutations(events))
    store = SqliteContextStore(str(tmp_path_factory.mktemp("ctx") / "c.db"))
    for event in shuffled:
        assert await store.index_event(event) is True
    for event in shuffled:
        assert await store.index_event(event) is False
    [summary] = await store.list_conversations("ws-a")
    entries = await store.entries("ws-a", summary.conversation_id)
    assert [e.source_event_id for e in entries] == [f"m{m:03d}" for m in sorted(minutes)]
    assert summary.event_count == len(minutes)
    await store.close()
