from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable

from shadow_chief_of_staff.application.runtime import Runtime, build_runtime
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.auth import HmacTokenAuthenticator
from shadow_chief_of_staff.core.decisions import Actor, DecisionStatus, Permission, Role
from shadow_chief_of_staff.core.errors import (
    AuthenticationError, AuthorizationDenied, DecisionNotFound, DuplicateApproval, ExecutionInProgress,
    InvalidSignature, RevalidationFailed, StaleDecision,
)
from shadow_chief_of_staff.core.events import ProcessingStatus
from shadow_chief_of_staff.integrations.webhook import sign_timestamped

BASE = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
TASK = "@budi tolong kirim laporan besok."
SECRET = "s" * 32


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **kwargs: float) -> None:
        self.now += timedelta(**kwargs)


class Harness:
    def __init__(self, rt: Runtime, clock: Clock, auth: HmacTokenAuthenticator, path: str) -> None:
        self.rt, self.clock, self.auth, self.path = rt, clock, auth, path

    def actor(self, name: str, workspace: str = "ws-a") -> Actor:
        return self.auth.authenticate(self.auth.issue(name, workspace))

    async def roles(self, workspace: str = "ws-a") -> None:
        await self.rt.access.bootstrap(workspace, "root")
        root = self.actor("root", workspace)
        for who, role in (("alice", Role.APPROVER), ("bob", Role.EXECUTOR), ("viv", Role.VIEWER)):
            await self.rt.access.grant(root, who, role)

    async def seed(self, content: str = TASK, workspace: str = "ws-a", sid: str = "e1", minutes: int = 0) -> None:
        await self.rt.ingestion.ingest_raw("webhook", {
            "workspace_id": workspace, "source_event_id": sid, "channel_id": "c", "thread_id": "t",
            "sender": {"id": "u1"}, "occurred_at": (BASE + timedelta(minutes=minutes)).isoformat(), "content": content,
        })
        await self.rt.drain()

    async def only(self, workspace: str = "ws-a"):
        [item] = await self.rt.decision_store.list_decisions(workspace)
        return item

    def sql(self, statement: str, *args: Any) -> None:
        connection = sqlite3.connect(self.path)
        connection.execute(statement, args)
        connection.commit()
        connection.close()


async def lifecycle(h: Harness) -> str:
    await h.seed()
    await h.roles()
    decision = await h.only()
    approved = await h.rt.decisions.approve(h.actor("alice"), decision.decision_id, decision.version)
    report = await h.rt.executor.execute(h.actor("bob"), decision.decision_id)
    audit = await h.rt.decision_store.list_audit("ws-a", subject_id=decision.decision_id)
    ok = (
        decision.status is DecisionStatus.PROPOSED and approved.approved_by == "alice"
        and report.decision.status is DecisionStatus.EXECUTED and report.decision.executed_by == "bob"
        and len(h.rt.ledger.list_items("ws-a")) == 1 and len(audit) >= 2
    )
    assert ok
    return "proposed, approved by alice, executed by bob, one ledger row, audit present"


async def stale_approval(h: Harness) -> str:
    await h.seed()
    await h.roles()
    decision = await h.only()
    await h.rt.decisions.start_review(h.actor("alice"), decision.decision_id)
    try:
        await h.rt.decisions.approve(h.actor("alice"), decision.decision_id, decision.version)
    except StaleDecision:
        return "approval with an outdated version was refused"
    raise AssertionError("stale version accepted")


async def concurrent_approval(h: Harness) -> str:
    await h.seed()
    await h.roles()
    await h.rt.access.grant(h.actor("root"), "carl", Role.APPROVER)
    decision = await h.only()
    results = await asyncio.gather(
        h.rt.decisions.approve(h.actor("alice"), decision.decision_id, decision.version),
        h.rt.decisions.approve(h.actor("carl"), decision.decision_id, decision.version),
        return_exceptions=True,
    )
    final = await h.only()
    approvals = [t for t in final.history if t.to_status is DecisionStatus.APPROVED]
    assert sum(not isinstance(r, Exception) for r in results) == 1 and len(approvals) == 1
    assert all(isinstance(r, (DuplicateApproval, StaleDecision)) for r in results if isinstance(r, Exception))
    return "two simultaneous approvers produced exactly one approval transition"


async def workspace_isolation(h: Harness) -> str:
    await h.seed(workspace="ws-a")
    await h.seed(workspace="ws-b", sid="x1")
    await h.roles("ws-a")
    await h.roles("ws-b")
    decision = await h.only("ws-a")
    for call in (
        lambda: h.rt.decisions.get(h.actor("alice", "ws-b"), decision.decision_id),
        lambda: h.rt.decisions.approve(h.actor("alice", "ws-b"), decision.decision_id, decision.version),
    ):
        try:
            await call()
        except (DecisionNotFound, AuthorizationDenied):
            continue
        raise AssertionError("cross workspace access succeeded")
    assert (await h.only("ws-a")).status is DecisionStatus.PROPOSED
    return "an approver of another workspace could neither read nor approve"


async def forged_identity(h: Harness) -> str:
    await h.seed()
    await h.roles()
    token = h.auth.issue("alice", "ws-a")
    forged = [
        token[:-3] + ("AAA" if not token.endswith("AAA") else "BBB"),
        HmacTokenAuthenticator("z" * 32).issue("alice", "ws-a"),
        "", "not-a-token", token.split(".")[0],
    ]
    for item in forged:
        try:
            h.auth.authenticate(item)
        except AuthenticationError:
            continue
        raise AssertionError("forged token accepted")
    decision = await h.only()
    for caller in (Actor("alice", "ws-a"), Actor("system:policy", "ws-a")):
        try:
            await h.rt.decisions.approve(caller, decision.decision_id, decision.version)
        except AuthorizationDenied:
            continue
        raise AssertionError("unsealed actor accepted")
    return "forged, foreign-secret, malformed tokens and hand-built actors were all refused"


async def evidence_tamper(h: Harness) -> str:
    await h.seed()
    await h.roles()
    decision = await h.only()
    await h.rt.decisions.approve(h.actor("alice"), decision.decision_id, decision.version)
    h.sql("UPDATE decisions SET evidence_json=?", json.dumps([{"event_id": str(decision.source_event_id), "quote": "palsu"}]))
    try:
        await h.rt.executor.execute(h.actor("bob"), decision.decision_id)
    except RevalidationFailed:
        assert h.rt.ledger.list_items("ws-a") == []
        return "tampered evidence blocked execution and the ledger stayed empty"
    raise AssertionError("tampered evidence executed")


async def idempotent_execution(h: Harness) -> str:
    await h.seed()
    await h.roles()
    decision = await h.only()
    await h.rt.decisions.approve(h.actor("alice"), decision.decision_id, decision.version)
    outcomes = await asyncio.gather(
        *[h.rt.executor.execute(h.actor("bob"), decision.decision_id) for _ in range(3)], return_exceptions=True
    )
    again = await h.rt.executor.execute(h.actor("bob"), decision.decision_id)
    assert again.outcome == "already_executed" and len(h.rt.ledger.list_items("ws-a")) == 1
    assert all(isinstance(o, ExecutionInProgress) or o.outcome in ("succeeded", "already_executed") for o in outcomes)
    return "three concurrent and one later execute produced one ledger row"


async def crash_recovery(h: Harness) -> str:
    await h.seed()
    await h.roles()
    decision = await h.only()
    await h.rt.decisions.approve(h.actor("alice"), decision.decision_id, decision.version)
    await h.rt.decision_store.claim_execution("ws-a", decision.decision_id, h.actor("bob"), Permission.EXECUTE, 60, h.clock())
    try:
        await h.rt.executor.execute(h.actor("bob"), decision.decision_id)
        raise AssertionError("executed while another attempt held the lease")
    except ExecutionInProgress:
        pass
    h.clock.advance(seconds=120)
    report = await h.rt.executor.execute(h.actor("bob"), decision.decision_id)
    assert report.outcome == "succeeded" and len(h.rt.ledger.list_items("ws-a")) == 1
    return "an abandoned attempt was blocked until its lease expired, then completed once"


async def followup_dedup(h: Harness) -> str:
    await h.seed("Saya akan menyelesaikan draft kontrak hari ini.")
    first = await h.rt.followups.evaluate("ws-a", BASE + timedelta(days=2))
    again = await h.rt.followups.evaluate("ws-a", BASE + timedelta(days=2))
    assert first.created >= 1 and again.created == 0 and again.active == first.active
    return "re-evaluating at the same time created no duplicate follow-ups"


async def retry_and_dead_letter(h: Harness) -> str:
    calls = {"n": 0}

    async def failing(context) -> None:
        calls["n"] += 1
        raise RuntimeError("scenario failure")

    settings = h.rt.settings.model_copy(update={"database_path": h.path + ".dlq.db", "max_attempts": 2})
    rt = build_runtime(settings, failing, clock=h.clock)
    await rt.start()
    try:
        result = await rt.ingestion.ingest_raw("webhook", {
            "workspace_id": "ws-d", "source_event_id": "d1", "channel_id": "c", "sender": {"id": "u"},
            "occurred_at": BASE.isoformat(), "content": "halo",
        })
        await rt.drain()
        dead = await rt.store.list_events("ws-d", status=ProcessingStatus.DEAD_LETTER)
        assert len(dead) == 1 and calls["n"] == 2
        await rt.replay.requeue_dead_letter("ws-d", result.event_id)
        await rt.drain()
        assert calls["n"] == 4
    finally:
        await rt.shutdown()
    return "handler failures exhausted retries into the dead letter and requeue retried them"


async def rebuild_preserves_history(h: Harness) -> str:
    await h.seed()
    await h.roles()
    decision = await h.only()
    await h.rt.decisions.approve(h.actor("alice"), decision.decision_id, decision.version)
    await h.rt.executor.execute(h.actor("bob"), decision.decision_id)

    def snapshot() -> tuple:
        connection = sqlite3.connect(h.path)
        try:
            return tuple(
                connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in ("decisions", "decision_transitions", "audit_log", "work_items", "execution_attempts", "policy_evaluations")
            )
        finally:
            connection.close()

    before = snapshot()
    summary = await h.rt.recovery.rebuild_intelligence("ws-a")
    after = snapshot()
    kept = await h.only()
    assert before == after and kept.status is DecisionStatus.EXECUTED and summary.preserved_candidates >= 1
    return "rebuild kept decisions, transitions, audit and ledger rows unchanged"


async def stale_webhook(h: Harness) -> str:
    rt = build_runtime(
        h.rt.settings.model_copy(update={
            "database_path": h.path + ".hook.db", "webhook_secret": "w" * 32, "webhook_require_timestamp": True,
        }),
        clock=h.clock,
    )
    await rt.start()
    try:
        body = json.dumps({
            "workspace_id": "ws-h", "source_event_id": "h1", "channel_id": "c", "sender": {"id": "u"},
            "occurred_at": BASE.isoformat(), "content": "halo",
        }).encode()
        old = int(time.time()) - 3600
        try:
            await rt.ingestion.ingest_signed("webhook", body, sign_timestamped("w" * 32, old, body), timestamp=old)
            raise AssertionError("stale timestamp accepted")
        except InvalidSignature:
            pass
        now = int(time.time())
        fresh = await rt.ingestion.ingest_signed("webhook", body, sign_timestamped("w" * 32, now, body), timestamp=now)
        assert fresh.created
    finally:
        await rt.shutdown()
    return "a signature with a one hour old timestamp was refused and a fresh one accepted"


SCENARIOS: list[tuple[str, Callable[[Harness], Awaitable[str]]]] = [
    ("human_approval_lifecycle", lifecycle),
    ("stale_approval_refused", stale_approval),
    ("concurrent_approval_single_winner", concurrent_approval),
    ("workspace_isolation", workspace_isolation),
    ("forged_identity_refused", forged_identity),
    ("evidence_tamper_blocks_execution", evidence_tamper),
    ("execution_idempotent", idempotent_execution),
    ("crash_recovery_after_lease", crash_recovery),
    ("followup_deduplicated", followup_dedup),
    ("retry_and_dead_letter_recovery", retry_and_dead_letter),
    ("rebuild_preserves_history", rebuild_preserves_history),
    ("stale_webhook_timestamp_refused", stale_webhook),
]


async def run_scenarios(directory: str | None = None) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for name, scenario in SCENARIOS:
        with tempfile.TemporaryDirectory(dir=directory) as scratch:
            path = os.path.join(scratch, "scenario.db")
            clock = Clock(BASE + timedelta(minutes=1))
            settings = Settings(
                database_path=path, worker_count=1, retry_base_delay_seconds=0, shutdown_timeout_seconds=30,
                max_attempts=3, auth_secret=SECRET,
            )
            rt = build_runtime(settings, clock=clock)
            await rt.start()
            harness = Harness(rt, clock, HmacTokenAuthenticator(SECRET), path)
            try:
                detail = await scenario(harness)
                results.append({"scenario": name, "passed": True, "detail": detail})
            except Exception as error:
                results.append({"scenario": name, "passed": False, "detail": f"{type(error).__name__}: {str(error)[:200]}"})
            finally:
                await rt.shutdown()
    return results
