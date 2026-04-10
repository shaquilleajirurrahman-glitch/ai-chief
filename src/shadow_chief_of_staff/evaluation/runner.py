from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from collections import Counter
from datetime import datetime, timedelta, timezone
from importlib import resources
from typing import Any

from shadow_chief_of_staff.application.runtime import build_runtime, Runtime
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.decisions import DecisionStatus
from shadow_chief_of_staff.core.errors import ScosError
from shadow_chief_of_staff.core.intelligence import CandidateKind, CandidateStatus, FilterVerdict
from shadow_chief_of_staff.infrastructure.sqlite_maintenance import verify_database

BASE = datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc)
RECEIVED = datetime(2026, 1, 2, 9, 0, tzinfo=timezone.utc)
KINDS = [kind.value for kind in CandidateKind]
CALIBRATION_NOTE = (
    "confidence calibration is not assessed: no calibrated provider exists and the labelled set is too small and "
    "not independent; scores of the rule based extractor are uncalibrated"
)
LIMITATIONS = (
    "the datasets are small and written by the implementer who knew the extraction rules, so they are not independent",
    "ground truth is author labelled and was not reviewed by a second person",
    "results describe the deterministic rule based extractor only; no real language model was executed",
    "precision and recall on this set must not be read as expected production accuracy",
)


def load_jsonl(name: str) -> tuple[list[dict[str, Any]], str]:
    data = resources.files("shadow_chief_of_staff.evaluation").joinpath("datasets", name).read_bytes()
    rows = [json.loads(line) for line in data.decode().splitlines() if line.strip()]
    return rows, hashlib.sha256(data).hexdigest()


def ratio(numerator: int, denominator: int) -> float | None:
    return round(numerator / denominator, 4) if denominator else None


def prf(tp: int, fp: int, fn: int) -> dict[str, Any]:
    precision, recall = ratio(tp, tp + fp), ratio(tp, tp + fn)
    f1 = round(2 * precision * recall / (precision + recall), 4) if precision and recall else (0.0 if tp + fp + fn else None)
    return {"tp": tp, "fp": fp, "fn": fn, "precision": precision, "recall": recall, "f1": f1}


def event_payload(case: dict[str, Any], message: dict[str, Any], content: str | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "workspace_id": f"eval-{case['id']}",
        "source_event_id": f"{case['id']}:{message['key']}",
        "channel_id": "eval",
        "thread_id": "t",
        "sender": {"id": message["sender"]},
        "event_type": message.get("event_type", "message_created"),
        "occurred_at": (BASE + timedelta(minutes=message["at"])).isoformat(),
    }
    text = message["content"] if content is None else content
    if text is not None:
        payload["content"] = text
    if "reply_to" in message:
        payload["attributes"] = {"reply_to": f"{case['id']}:{message['reply_to']}"}
    return payload


async def observe(rt: Runtime, case: dict[str, Any], ids: dict[str, Any]) -> dict[str, Any]:
    workspace = f"eval-{case['id']}"
    observed: dict[str, Any] = {}
    for key, event_id in ids.items():
        result = await rt.intelligence_store.get_result(workspace, event_id)
        candidates = await rt.intelligence_store.list_candidates(workspace, event_id=event_id, limit=100)
        kinds = sorted({c.draft.kind.value for c in candidates if c.status is not CandidateStatus.REJECTED})
        observed[key] = {
            "relevant": result is not None and result.verdict is FilterVerdict.RELEVANT,
            "kinds": kinds,
            "statuses": Counter(c.status.value for c in candidates),
        }
    return observed


def score_cases(cases: list[dict[str, Any]], observations: dict[str, dict[str, Any]]) -> dict[str, Any]:
    confusion = Counter()
    kind_counts = {kind: Counter() for kind in KINDS}
    false_positives: list[str] = []
    false_negatives: list[str] = []
    wrong_filter: list[str] = []
    by_category: dict[str, Counter] = {}
    for case in cases:
        category = by_category.setdefault(case["category"], Counter())
        for key, expected in case["expect"].items():
            seen = observations[case["id"]][key]
            label = f"{case['id']}:{key}"
            predicted_relevant = seen["relevant"]
            if predicted_relevant and expected["relevant"]:
                confusion["tp"] += 1
            elif predicted_relevant:
                confusion["fp"] += 1
            elif expected["relevant"]:
                confusion["fn"] += 1
            else:
                confusion["tn"] += 1
            if seen["relevant"] != expected["relevant"]:
                wrong_filter.append(label)
            for kind in KINDS:
                predicted, truth = kind in seen["kinds"], kind in expected["kinds"]
                if predicted and truth:
                    kind_counts[kind]["tp"] += 1
                    category["tp"] += 1
                elif predicted:
                    kind_counts[kind]["fp"] += 1
                    category["fp"] += 1
                    false_positives.append(f"{label}={kind}")
                elif truth:
                    kind_counts[kind]["fn"] += 1
                    category["fn"] += 1
                    false_negatives.append(f"{label}={kind}")
    micro = Counter()
    for counts in kind_counts.values():
        micro.update(counts)
    return {
        "noise_filter": {
            "tp": confusion["tp"], "fp": confusion["fp"], "tn": confusion["tn"], "fn": confusion["fn"],
            "precision": ratio(confusion["tp"], confusion["tp"] + confusion["fp"]),
            "recall": ratio(confusion["tp"], confusion["tp"] + confusion["fn"]),
            "misjudged": sorted(wrong_filter),
        },
        "extraction_by_kind": {kind: prf(c["tp"], c["fp"], c["fn"]) for kind, c in kind_counts.items()},
        "extraction_micro": prf(micro["tp"], micro["fp"], micro["fn"]),
        "extraction_by_category": {name: prf(c["tp"], c["fp"], c["fn"]) for name, c in sorted(by_category.items())},
        "false_positives": sorted(false_positives),
        "false_negatives": sorted(false_negatives),
    }


async def evidence_audit(rt: Runtime, workspaces: list[str]) -> dict[str, Any]:
    checked = invalid = leaks = 0
    problems: list[str] = []
    for workspace in workspaces:
        candidates = await rt.intelligence_store.list_candidates(workspace, limit=500)
        events = {
            stored.event.event_id: stored.event
            for stored in await rt.store.list_events(workspace, limit=500)
        }
        for candidate in candidates:
            if candidate.status is CandidateStatus.REJECTED:
                continue
            for span in candidate.draft.evidence:
                checked += 1
                event = events.get(span.event_id)
                if event is None:
                    leaks += 1
                    problems.append(f"{workspace}:outside_workspace")
                elif span.quote not in (event.content or ""):
                    invalid += 1
                    problems.append(f"{workspace}:quote_mismatch")
    return {"spans_checked": checked, "quote_mismatches": invalid, "cross_workspace_references": leaks, "problems": sorted(problems)}


async def run_conversations(rt: Runtime, cases: list[dict[str, Any]]) -> dict[str, Any]:
    observations: dict[str, dict[str, Any]] = {}
    structural: list[dict[str, Any]] = []
    rebuild_report: list[dict[str, Any]] = []
    for case in cases:
        workspace = f"eval-{case['id']}"
        by_key = {message["key"]: message for message in case["messages"]}
        ids: dict[str, Any] = {}
        for key in case.get("deliver") or [message["key"] for message in case["messages"]]:
            message = by_key[key]
            for delivery in range(message.get("deliveries", 1)):
                content = message["content"]
                if delivery and "redeliver_content" in message:
                    content = message["redeliver_content"]
                result = await rt.ingestion.ingest_raw("webhook", event_payload(case, message, content), received_at=RECEIVED)
                ids.setdefault(key, result.event_id)
            await rt.drain()
        observations[case["id"]] = await observe(rt, case, ids)
        if "expect_order" in case:
            summary = await rt.context.conversation_of(workspace, ids[case["expect_order"][0]])
            conversation = await rt.context.get_conversation(workspace, summary.conversation_id)
            order = [entry.event.source_event_id.split(":", 1)[1] for entry in conversation.entries]
            structural.append({"case": case["id"], "check": "ordering", "passed": order == case["expect_order"]})
        if "expect_events" in case:
            count = len(await rt.store.list_events(workspace, limit=500))
            structural.append({"case": case["id"], "check": "deduplication", "passed": count == case["expect_events"]})
        if case.get("expect_content_preserved"):
            message = case["messages"][0]
            stored = (await rt.store.get_many(workspace, [ids[message["key"]]]))[ids[message["key"]]]
            structural.append({"case": case["id"], "check": "first_delivery_content_preserved", "passed": stored.event.content == message["content"]})
        if case.get("rebuild"):
            before = observations[case["id"]]
            await rt.recovery.rebuild_intelligence(workspace)
            after = await observe(rt, case, ids)
            scored_before = score_cases([case], {case["id"]: before})["extraction_micro"]
            scored_after = score_cases([case], {case["id"]: after})["extraction_micro"]
            rebuild_report.append({"case": case["id"], "before": scored_before, "after": scored_after})
    return {"observations": observations, "structural": structural, "rebuild": rebuild_report}


async def run_malformed(rt: Runtime, cases: list[dict[str, Any]]) -> dict[str, Any]:
    wrong: list[str] = []
    unexpected_errors: list[str] = []
    for case in cases:
        try:
            await rt.ingestion.ingest_raw("webhook", case["raw"], received_at=RECEIVED)
            accepted = True
        except ScosError:
            accepted = False
        except Exception as error:
            accepted = False
            unexpected_errors.append(f"{case['id']}:{type(error).__name__}")
        if accepted != case["accept"]:
            wrong.append(case["id"])
    correct = len(cases) - len(wrong)
    return {
        "cases": len(cases), "correct": correct, "accuracy": ratio(correct, len(cases)),
        "misclassified": sorted(wrong), "unexpected_exception_types": sorted(unexpected_errors),
    }


async def invariants(rt: Runtime, workspaces: list[str], path: str) -> dict[str, Any]:
    advanced = executed = ledger_rows = 0
    policy = Counter()
    decisions_total = 0
    for workspace in workspaces:
        for decision in await rt.decision_store.list_decisions(workspace, limit=500):
            decisions_total += 1
            policy[decision.policy_outcome.value] += 1
            if decision.status is not DecisionStatus.PROPOSED:
                advanced += 1
            if decision.status is DecisionStatus.EXECUTED:
                executed += 1
        ledger_rows += len(rt.ledger.list_items(workspace))
    report = verify_database(path)
    return {
        "decisions_created": decisions_total,
        "policy_outcomes": dict(sorted(policy.items())),
        "decisions_advanced_without_human": advanced,
        "executions": executed,
        "ledger_rows": ledger_rows,
        "database_verification": {
            "integrity_ok": report["integrity_ok"], "foreign_key_violations": report["foreign_key_violations"],
            "missing_tables": report["missing_tables"], "schema_version": report["schema_version"],
        },
    }


async def run_evaluation(directory: str | None = None) -> dict[str, Any]:
    conversations, conversations_sha = load_jsonl("conversations.jsonl")
    malformed, malformed_sha = load_jsonl("malformed.jsonl")
    with tempfile.TemporaryDirectory(dir=directory) as scratch:
        path = os.path.join(scratch, "evaluation.db")
        settings = Settings(
            database_path=path, worker_count=1, retry_base_delay_seconds=0, shutdown_timeout_seconds=30,
            queue_maxsize=1000,
        )
        rt = build_runtime(settings, clock=lambda: RECEIVED)
        await rt.start()
        try:
            run = await run_conversations(rt, conversations)
            malformed_report = await run_malformed(rt, malformed)
            workspaces = [f"eval-{case['id']}" for case in conversations]
            scores = score_cases(conversations, run["observations"])
            structural = run["structural"]
            report = {
                "datasets": {
                    "conversations": {"cases": len(conversations), "messages": sum(len(c["messages"]) for c in conversations), "sha256": conversations_sha},
                    "malformed": {"cases": len(malformed), "sha256": malformed_sha},
                },
                "limitations": list(LIMITATIONS),
                "calibration": CALIBRATION_NOTE,
                **scores,
                "evidence": await evidence_audit(rt, workspaces),
                "malformed_input": malformed_report,
                "structural_checks": {
                    "total": len(structural),
                    "passed": sum(1 for item in structural if item["passed"]),
                    "failed": sorted(f"{item['case']}:{item['check']}" for item in structural if not item["passed"]),
                },
                "late_arrival_rebuild": run["rebuild"],
                "invariants": await invariants(rt, workspaces, path),
            }
        finally:
            await rt.shutdown()
    return report


def compare(current: dict[str, Any], baseline: dict[str, Any]) -> dict[str, Any]:
    differences: list[str] = []

    def walk(a: Any, b: Any, trail: str) -> None:
        if isinstance(a, dict) and isinstance(b, dict):
            for key in sorted(set(a) | set(b)):
                walk(a.get(key), b.get(key), f"{trail}.{key}" if trail else key)
        elif a != b:
            differences.append(f"{trail}: baseline={b!r} current={a!r}")

    walk(current, baseline, "")
    return {"identical": not differences, "differences": differences}


async def run_full(directory: str | None = None) -> dict[str, Any]:
    from shadow_chief_of_staff.evaluation.scenarios import run_scenarios

    report = await run_evaluation(directory)
    scenarios = await run_scenarios(directory)
    report["scenarios"] = {
        "total": len(scenarios),
        "passed": sum(1 for item in scenarios if item["passed"]),
        "results": scenarios,
    }
    return report
