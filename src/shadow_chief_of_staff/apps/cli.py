from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from uuid import UUID

from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.errors import ScosError
from shadow_chief_of_staff.core.events import ProcessingStatus
from shadow_chief_of_staff.core.intelligence import CandidateKind, CandidateStatus, FilterVerdict
from shadow_chief_of_staff.infrastructure.logging import configure_logging

logger = logging.getLogger("scos")


async def run_context(runtime, args: argparse.Namespace) -> None:
    service = runtime.context
    if args.context_command == "sync":
        print(json.dumps({"indexed": await service.sync(args.workspace)}))
    elif args.context_command == "conversations":
        for item in await service.list_conversations(args.workspace, channel_id=args.channel):
            print(json.dumps({"conversation_id": item.conversation_id, "kind": item.kind.value,
                              "channel_id": item.channel_id, "thread_id": item.thread_id,
                              "event_count": item.event_count}))
    elif args.context_command == "show":
        context = await service.get_conversation(args.workspace, args.conversation_id, limit=args.limit)
        for entry in context.entries:
            print(json.dumps({"event_id": str(entry.event.event_id), "occurred_at": entry.event.occurred_at.isoformat(),
                              "source_event_id": entry.event.source_event_id, "relations": len(entry.relations)}))
    elif args.context_command == "around":
        window = await service.around(args.workspace, UUID(args.event_id), before=args.before, after=args.after)
        for entry in window.entries:
            print(json.dumps({"event_id": str(entry.event.event_id), "occurred_at": entry.event.occurred_at.isoformat(),
                              "anchor": entry.event.event_id == window.anchor_event_id}))


async def run_intel(runtime, args: argparse.Namespace) -> None:
    if args.intel_command == "run":
        print(json.dumps({"processed": await runtime.intelligence.process_workspace(args.workspace)}))
    elif args.intel_command == "results":
        verdict = FilterVerdict(args.verdict) if args.verdict else None
        for item in await runtime.intelligence_store.list_results(args.workspace, verdict=verdict):
            print(json.dumps({"event_id": str(item.event_id), "verdict": item.verdict.value,
                              "filter_reason": item.filter_reason.value if item.filter_reason else None,
                              "provider": item.routing.provider if item.routing else None,
                              "candidates": len(item.candidate_ids)}))
    elif args.intel_command == "candidates":
        status = CandidateStatus(args.status) if args.status else None
        kind = CandidateKind(args.kind) if args.kind else None
        for item in await runtime.intelligence_store.list_candidates(args.workspace, status=status, kind=kind):
            print(json.dumps({"candidate_id": item.candidate_id, "kind": item.draft.kind.value,
                              "status": item.status.value, "basis": item.draft.basis.value,
                              "summary": item.draft.summary, "source_event_id": str(item.draft.source_event_id),
                              "uncertainty": [flag.value for flag in item.draft.uncertainty],
                              "reasons": [reason.reason.value for reason in item.reasons]}))


async def run(args: argparse.Namespace, settings: Settings) -> int:
    runtime = build_runtime(settings)
    exit_code = 0
    try:
        await runtime.start()
        if args.command == "ingest":
            for line in sys.stdin:
                if not line.strip():
                    continue
                try:
                    result = await runtime.ingestion.ingest_raw("webhook", json.loads(line))
                except (ScosError, json.JSONDecodeError) as error:
                    exit_code = 1
                    print(json.dumps({"error": str(error)}))
                    continue
                print(json.dumps({"event_id": str(result.event_id), "created": result.created,
                                  "status": result.status.value, "payload_conflict": result.payload_conflict}))
            await runtime.drain()
        elif args.command == "list":
            status = ProcessingStatus(args.status) if args.status else None
            for stored in await runtime.replay.list_events(args.workspace, status=status, limit=args.limit):
                print(json.dumps({"event_id": str(stored.event.event_id), "status": stored.status.value,
                                  "attempts": stored.attempts, "last_error": stored.last_error}))
        elif args.command == "replay":
            run_record = await runtime.replay.replay_event(args.workspace, UUID(args.event_id))
            await runtime.drain()
            final = await runtime.store.get_replay(args.workspace, run_record.replay_id)
            print(json.dumps({"replay_id": str(final.replay_id), "status": final.status.value}))
        elif args.command == "context":
            await run_context(runtime, args)
        elif args.command == "intel":
            await run_intel(runtime, args)
        elif args.command == "requeue":
            await runtime.replay.requeue_dead_letter(args.workspace, UUID(args.event_id))
            await runtime.drain()
    except ScosError as error:
        print(json.dumps({"error": str(error)}))
        exit_code = 1
    finally:
        await runtime.shutdown()
    return exit_code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="scos")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("ingest")
    listing = commands.add_parser("list")
    listing.add_argument("--workspace", required=True)
    listing.add_argument("--status", choices=[s.value for s in ProcessingStatus])
    listing.add_argument("--limit", type=int, default=100)
    context = commands.add_parser("context")
    context_commands = context.add_subparsers(dest="context_command", required=True)
    for name in ("sync", "conversations", "show", "around"):
        sub = context_commands.add_parser(name)
        sub.add_argument("--workspace", required=True)
        if name == "conversations":
            sub.add_argument("--channel")
        if name == "show":
            sub.add_argument("--conversation-id", required=True)
            sub.add_argument("--limit", type=int)
        if name == "around":
            sub.add_argument("--event-id", required=True)
            sub.add_argument("--before", type=int, default=5)
            sub.add_argument("--after", type=int, default=5)
    intel = commands.add_parser("intel")
    intel_commands = intel.add_subparsers(dest="intel_command", required=True)
    for name in ("run", "results", "candidates"):
        sub = intel_commands.add_parser(name)
        sub.add_argument("--workspace", required=True)
        if name == "results":
            sub.add_argument("--verdict", choices=[v.value for v in FilterVerdict])
        if name == "candidates":
            sub.add_argument("--status", choices=[v.value for v in CandidateStatus])
            sub.add_argument("--kind", choices=[v.value for v in CandidateKind])
    for name in ("replay", "requeue"):
        sub = commands.add_parser(name)
        sub.add_argument("--workspace", required=True)
        sub.add_argument("--event-id", required=True)
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    configure_logging(settings.log_level, sys.stderr)
    return asyncio.run(run(args, settings))
