import asyncio
import io
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from shadow_chief_of_staff.application.actions import ActionRegistry
from shadow_chief_of_staff.application.policy import PolicyConfig, PolicyEngine
from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.core.context import conversation_ref
from shadow_chief_of_staff.core.auth import HmacTokenAuthenticator
from shadow_chief_of_staff.core.decisions import (
    ACTION_FOR_KIND,
    TRANSITIONS,
    ActionImpact,
    ActionOutcome,
    ActionSpec,
    Actor,
    DecisionStatus,
    ExecutionStatus,
    FollowUpKind,
    FollowUpStatus,
    Permission,
    PolicyCode,
    PolicyOutcome,
    Role,
)
from shadow_chief_of_staff.core.errors import (
    AuthenticationError,
    AuthorizationDenied,
    DecisionNotFound,
    DuplicateApproval,
    ExecutionInProgress,
    InvalidTransition,
    PolicyBlocked,
    RevalidationFailed,
    StaleDecision,
)
from shadow_chief_of_staff.core.intelligence import (
    CandidateDraft,
    CandidateKind,
    CandidateStatus,
    Complexity,
    CoordinationCandidate,
    EvidenceSpan,
    TaskType,
    UncertaintyFlag,
)

from conftest import raw_payload

BASE = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
TASK = "@budi tolong kirim laporan besok."
SECOND_TASK = "@sari tolong siapkan slide besok."
AUTO = {"policy_auto_action_types": "ledger.create_task", "policy_calibrated_providers": "calibrated"}


class Clock:
    def __init__(self, now):
        self.now = now

    def __call__(self):
        return self.now

    def advance(self, **kwargs):
        self.now += timedelta(**kwargs)


class CalibratedProvider:
    name = "calibrated"
    deterministic = False
    task_types = frozenset({TaskType.EXTRACTION})
    max_complexity = Complexity.HIGH

    def __init__(self, quote=None):
        self.quote = quote

    async def available(self):
        return True

    async def extract(self, request):
        event = request.event
        text = event.content or ""
        if "catat" not in text:
            return []
        return [{
            "kind": "task", "summary": text, "source_event_id": event.event_id,
            "evidence": [{"event_id": event.event_id, "quote": self.quote or text}],
            "basis": "direct", "score": 0.6 if "rendah" in text else 0.95, "owner": "budi",
        }]


class Recording:
    def __init__(self, fail_first=0, delay=0.0, confirm=True, gate=None):
        self.requests = []
        self.fail_first = fail_first
        self.delay = delay
        self.confirm = confirm
        self.gate = gate
        self.started = asyncio.Event()

    async def execute(self, request):
        self.requests.append(request)
        self.started.set()
        if self.gate is not None:
            await self.gate.wait()
        if self.delay:
            await asyncio.sleep(self.delay)
        if len(self.requests) <= self.fail_first:
            raise RuntimeError("boom")
        return ActionOutcome(confirmed=self.confirm, detail="unconfirmed", result={"ok": True})


@pytest.fixture
async def make(settings):
    runtimes = []

    async def factory(clock=None, providers=None, extra_actions=None, **overrides):
        runtime = build_runtime(
            settings.model_copy(update=overrides), providers=providers,
            clock=clock or Clock(BASE + timedelta(minutes=1)), extra_actions=extra_actions,
        )
        await runtime.start()
        runtimes.append(runtime)
        return runtime

    yield factory
    for runtime in runtimes:
        await runtime.shutdown()


AUTH = HmacTokenAuthenticator("k" * 32)


def A(name, workspace="ws-a"):
    try:
        return AUTH.authenticate(AUTH.issue(name, workspace))
    except AuthenticationError:
        return Actor(name, workspace)


async def setup_roles(rt, workspace="ws-a"):
    await rt.access.bootstrap(workspace, "root")
    root = A("root", workspace)
    for who, role in [("alice", Role.APPROVER), ("bob", Role.EXECUTOR), ("vic", Role.VIEWER),
                      ("pat", Role.PROPOSER), ("rev", Role.REVIEWER)]:
        await rt.access.grant(root, who, role)
    return root


async def seed(rt, content=TASK, workspace="ws-a", sid="e1", minutes=0, **overrides):
    payload = raw_payload(
        workspace_id=workspace, source_event_id=sid, content=content, thread_id="t",
        occurred_at=(BASE + timedelta(minutes=minutes)).isoformat(), **overrides,
    )
    result = await rt.ingestion.ingest_raw("webhook", payload)
    await rt.drain()
    return result.event_id


async def decisions(rt, workspace="ws-a", **kwargs):
    return await rt.decision_store.list_decisions(workspace, **kwargs)


async def one(rt, workspace="ws-a"):
    [item] = await decisions(rt, workspace)
    return item


async def approved(rt, workspace="ws-a"):
    await setup_roles(rt, workspace)
    decision = await one(rt, workspace)
    return await rt.decisions.approve(A("alice", workspace), decision.decision_id, decision.version)


def sql(rt, statement, *args):
    connection = sqlite3.connect(rt.settings.database_path)
    connection.execute(statement, args)
    connection.commit()
    connection.close()


def candidate_of(kind="task", score=0.95, provider="calibrated", status=CandidateStatus.VERIFIED,
                 uncertainty=(), basis="direct"):
    event_id = uuid4()
    draft = CandidateDraft(
        kind=kind, summary="do it", source_event_id=event_id, evidence=[EvidenceSpan(event_id=event_id, quote="do it")],
        basis=basis, score=score, owner="budi" if kind == "task" else None, uncertainty=list(uncertainty),
    )
    return CoordinationCandidate("c1", "ws-a", draft, status, (), provider, False)


def engine(extra=None, **config):
    registry = ActionRegistry()
    registry.register(ActionSpec("ledger.create_task"), object())
    for spec in extra or []:
        registry.register(spec, object())
    base = {"auto_action_types": ("ledger.create_task",), "calibrated_providers": ("calibrated",), "min_auto_score": 0.9}
    return PolicyEngine(PolicyConfig(**{**base, **config}), registry)


def codes(evaluation):
    return {finding.code for finding in evaluation.findings}


def test_transition_table_is_explicit():
    assert set(TRANSITIONS) == set(DecisionStatus)
    for terminal in (DecisionStatus.REJECTED, DecisionStatus.EXECUTED, DecisionStatus.CANCELLED, DecisionStatus.EXPIRED):
        assert TRANSITIONS[terminal] == frozenset()
    assert [s for s, to in TRANSITIONS.items() if DecisionStatus.EXECUTED in to] == [DecisionStatus.APPROVED]
    assert not any(DecisionStatus.PROPOSED in to for to in TRANSITIONS.values())


def test_policy_default_never_auto_for_uncalibrated_regex_scores():
    evaluation = engine(calibrated_providers=()).evaluate(candidate_of(provider="rule_based", score=1.0), "ledger.create_task")
    assert evaluation.outcome is PolicyOutcome.REQUIRES_REVIEW
    assert PolicyCode.UNCALIBRATED_SCORE in codes(evaluation)
    assert evaluation.extraction_score == 1.0 and not evaluation.score_calibrated
    assert evaluation.evidence_status is CandidateStatus.VERIFIED


def test_policy_auto_eligible_only_when_every_condition_holds():
    assert engine().evaluate(candidate_of(), "ledger.create_task").outcome is PolicyOutcome.AUTO_ELIGIBLE
    low = engine().evaluate(candidate_of(score=0.89), "ledger.create_task")
    assert low.outcome is PolicyOutcome.REQUIRES_REVIEW and PolicyCode.BELOW_THRESHOLD in codes(low)
    assert PolicyCode.NOT_AUTO_ALLOWED in codes(engine(auto_action_types=()).evaluate(candidate_of(), "ledger.create_task"))


@pytest.mark.parametrize("flag,code", [
    (UncertaintyFlag.CONFLICTING_EVIDENCE, PolicyCode.CONFLICTING_EVIDENCE),
    (UncertaintyFlag.MISSING_DEADLINE, PolicyCode.UNCERTAINTY),
    (UncertaintyFlag.HEDGED_LANGUAGE, PolicyCode.UNCERTAINTY),
])
def test_policy_uncertainty_and_conflict_require_review(flag, code):
    evaluation = engine().evaluate(candidate_of(uncertainty=[flag]), "ledger.create_task")
    assert evaluation.outcome is PolicyOutcome.REQUIRES_REVIEW and code in codes(evaluation)


def test_policy_inferred_and_needs_review_candidates_require_review():
    inferred = candidate_of(basis="inferred")
    assert PolicyCode.INFERRED_BASIS in codes(engine().evaluate(inferred, "ledger.create_task"))
    pending = candidate_of(status=CandidateStatus.NEEDS_REVIEW)
    assert PolicyCode.NEEDS_REVIEW_STATUS in codes(engine().evaluate(pending, "ledger.create_task"))


def test_policy_blocks_rejected_candidates_and_unlisted_actions():
    assert engine().evaluate(candidate_of(status=CandidateStatus.REJECTED), "ledger.create_task").outcome is PolicyOutcome.BLOCKED
    unlisted = engine().evaluate(candidate_of(), "ext.delete_everything")
    assert unlisted.outcome is PolicyOutcome.BLOCKED and PolicyCode.ACTION_NOT_ALLOWLISTED in codes(unlisted)


def test_policy_never_auto_approves_high_impact_external_or_irreversible_on_score_alone():
    risky = ActionSpec("ext.wire", ActionImpact.HIGH, external=True, reversible=False)
    evaluation = engine([risky], auto_action_types=("ext.wire",)).evaluate(candidate_of(score=1.0), "ext.wire")
    assert evaluation.outcome is PolicyOutcome.REQUIRES_REVIEW
    assert {PolicyCode.HIGH_IMPACT, PolicyCode.EXTERNAL_ACTION, PolicyCode.IRREVERSIBLE_ACTION} <= codes(evaluation)


async def test_candidate_becomes_traceable_proposal_never_an_approval(make):
    rt = await make()
    event_id = await seed(rt)
    decision = await one(rt)
    stored = (await rt.store.get_many("ws-a", [event_id]))[event_id].event
    assert decision.status is DecisionStatus.PROPOSED and decision.approved_by is None
    assert decision.policy_outcome is PolicyOutcome.REQUIRES_REVIEW
    assert decision.source_event_id == event_id and decision.kind is CandidateKind.TASK
    assert decision.conversation_id == conversation_ref(stored).conversation_id
    assert decision.evidence[0].event_id == event_id and decision.evidence[0].quote in stored.content
    assert [(t.to_status, t.actor_id) for t in decision.history] == [(DecisionStatus.PROPOSED, "system:registry")]
    assert await rt.intelligence_store.get_candidate("ws-a", decision.candidate_id) is not None
    [evaluation] = await rt.decision_store.list_evaluations("ws-a", decision.candidate_id)
    assert evaluation["stage"] == "intake" and evaluation["outcome"] == "requires_review"
    assert {"uncalibrated_score", "not_auto_allowed"} <= {f["code"] for f in evaluation["findings"]}


async def test_registration_is_idempotent_and_replay_safe(make):
    rt = await make()
    event_id = await seed(rt)
    summary = await rt.decisions.register_candidates("ws-a")
    assert (summary.created, summary.existing) == (0, 1)
    await rt.replay.replay_event("ws-a", event_id)
    await rt.drain()
    decision = await one(rt)
    assert len(decision.history) == 1


async def test_rejected_candidate_gets_no_decision_but_policy_is_recorded(make):
    rt = await make(providers=[CalibratedProvider(quote="teks karangan")], **AUTO)
    await seed(rt, "catat sesuatu")
    assert await decisions(rt) == []
    [candidate] = await rt.intelligence_store.list_candidates("ws-a")
    assert candidate.status is CandidateStatus.REJECTED
    [evaluation] = await rt.decision_store.list_evaluations("ws-a", candidate.candidate_id)
    assert evaluation["outcome"] == "blocked"
    await rt.access.bootstrap("ws-a", "root")
    with pytest.raises(PolicyBlocked):
        await rt.decisions.propose(A("root"), candidate.candidate_id)
    assert await decisions(rt) == []


async def test_manual_proposal_requires_permission_and_is_idempotent(make):
    rt = await make()
    await seed(rt)
    await setup_roles(rt)
    [candidate] = await rt.intelligence_store.list_candidates("ws-a")
    with pytest.raises(AuthorizationDenied):
        await rt.decisions.propose(A("vic"), candidate.candidate_id)
    again = await rt.decisions.propose(A("pat"), candidate.candidate_id)
    assert again.decision_id == (await one(rt)).decision_id and len(await decisions(rt)) == 1


async def test_rbac_denies_by_default_and_enforces_each_permission(make):
    rt = await make()
    await seed(rt)
    await setup_roles(rt)
    decision = await one(rt)
    for who in ("mallory", ""):
        with pytest.raises(AuthorizationDenied):
            await rt.decisions.list(A(who))
    with pytest.raises(AuthorizationDenied):
        await rt.decisions.list(A("alice", ""))
    assert [d.decision_id for d in await rt.decisions.list(A("vic"))] == [decision.decision_id]
    for who in ("vic", "pat", "bob", "rev"):
        with pytest.raises(AuthorizationDenied):
            await rt.decisions.approve(A(who), decision.decision_id, decision.version)
    for who in ("vic", "pat", "bob", "rev"):
        with pytest.raises(AuthorizationDenied):
            await rt.decisions.reject(A(who), decision.decision_id)
    with pytest.raises(AuthorizationDenied):
        await rt.decisions.start_review(A("alice-nobody"), decision.decision_id)
    assert (await rt.decisions.start_review(A("rev"), decision.decision_id)).status is DecisionStatus.UNDER_REVIEW
    assert (await one(rt)).approved_by is None


async def test_privilege_escalation_is_blocked(make):
    rt = await make()
    root = await setup_roles(rt)
    with pytest.raises(AuthorizationDenied):
        await rt.access.grant(A("alice"), "alice", Role.ADMIN)
    with pytest.raises(AuthorizationDenied):
        await rt.access.grant(A("mallory"), "mallory", Role.ADMIN)
    with pytest.raises(AuthorizationDenied):
        await rt.access.grant(root, "system:policy", Role.ADMIN)
    with pytest.raises(AuthorizationDenied):
        await rt.access.revoke(root, "root", Role.ADMIN)
    with pytest.raises(AuthorizationDenied):
        await rt.access.bootstrap("ws-a", "alice")
    assert Role.ADMIN not in await rt.decision_store.roles_of("ws-a", "alice")
    assert not await rt.access.can(Actor("system:policy", "ws-a"), Permission.APPROVE)
    denied = [r for r in await rt.decision_store.list_audit("ws-a") if r.outcome == "denied"]
    assert {"alice", "mallory"} <= {r.actor_id for r in denied}


async def test_cross_workspace_access_is_impossible(make):
    rt = await make()
    await seed(rt)
    await seed(rt, workspace="ws-b")
    await setup_roles(rt, "ws-a")
    await setup_roles(rt, "ws-b")
    a, b = await one(rt, "ws-a"), await one(rt, "ws-b")
    assert a.decision_id != b.decision_id and a.workspace_id == "ws-a" and b.workspace_id == "ws-b"
    with pytest.raises(DecisionNotFound):
        await rt.decisions.get(A("alice", "ws-b"), a.decision_id)
    with pytest.raises(DecisionNotFound):
        await rt.decisions.approve(A("alice", "ws-b"), a.decision_id, a.version)
    with pytest.raises(DecisionNotFound):
        await rt.decision_store.transition("ws-b", a.decision_id, DecisionStatus.REJECTED, A("alice", "ws-b"), None, None, Permission.REJECT, BASE)
    carol = A("carol", "ws-b")
    await rt.access.grant(A("root", "ws-b"), "carol", Role.ADMIN)
    with pytest.raises(AuthorizationDenied):
        await rt.decisions.approve(A("alice", "ws-c"), a.decision_id, a.version)
    with pytest.raises(AuthorizationDenied):
        await rt.decision_store.transition("ws-a", a.decision_id, DecisionStatus.APPROVED, carol, None, None, Permission.APPROVE, BASE)
    assert [d.decision_id for d in await rt.decisions.list(A("vic", "ws-b"))] == [b.decision_id]
    assert (await one(rt, "ws-a")).status is DecisionStatus.PROPOSED


async def test_review_approve_with_stale_and_duplicate_protection(make):
    rt = await make()
    await seed(rt)
    root = await setup_roles(rt)
    await rt.access.grant(root, "carl", Role.APPROVER)
    decision = await one(rt)
    reviewed = await rt.decisions.start_review(A("rev"), decision.decision_id, reason="looking")
    assert reviewed.version == 2
    with pytest.raises(StaleDecision):
        await rt.decisions.approve(A("alice"), decision.decision_id, decision.version)
    approved_decision = await rt.decisions.approve(A("alice"), decision.decision_id, reviewed.version, "ok")
    assert approved_decision.status is DecisionStatus.APPROVED and approved_decision.approved_by == "alice"
    assert [t.actor_id for t in approved_decision.history] == ["system:registry", "rev", "alice"]
    assert approved_decision.history[-1].reason == "ok"
    retried = await rt.decisions.approve(A("alice"), decision.decision_id, reviewed.version)
    assert len(retried.history) == 3 and retried.version == approved_decision.version
    with pytest.raises(DuplicateApproval):
        await rt.decisions.approve(A("carl"), decision.decision_id, approved_decision.version)


async def test_reject_and_cancel_record_actor_reason_and_are_final(make):
    rt = await make()
    await seed(rt)
    await seed(rt, SECOND_TASK, sid="e2", minutes=1)
    await setup_roles(rt)
    first, second = sorted(await decisions(rt), key=lambda d: d.description)
    rejected = await rt.decisions.reject(A("alice"), first.decision_id, reason="not needed")
    assert rejected.status is DecisionStatus.REJECTED
    assert (rejected.history[-1].actor_id, rejected.history[-1].reason) == ("alice", "not needed")
    with pytest.raises(InvalidTransition):
        await rt.decisions.approve(A("alice"), first.decision_id, rejected.version)
    cancelled = await rt.decisions.cancel(A("alice"), second.decision_id, reason="dup")
    assert cancelled.status is DecisionStatus.CANCELLED
    with pytest.raises(InvalidTransition):
        await rt.decisions.start_review(A("rev"), second.decision_id)


async def test_concurrent_approvals_yield_one_approval(make):
    rt = await make()
    await seed(rt)
    root = await setup_roles(rt)
    await rt.access.grant(root, "carl", Role.APPROVER)
    decision = await one(rt)
    results = await asyncio.gather(
        rt.decisions.approve(A("alice"), decision.decision_id, decision.version),
        rt.decisions.approve(A("carl"), decision.decision_id, decision.version),
        return_exceptions=True,
    )
    assert sum(not isinstance(r, Exception) for r in results) == 1
    assert [type(r) for r in results if isinstance(r, Exception)][0] in (DuplicateApproval, StaleDecision)
    final = await one(rt)
    assert len([t for t in final.history if t.to_status is DecisionStatus.APPROVED]) == 1
    winner = A(final.approved_by)
    same = await asyncio.gather(*[rt.decisions.approve(winner, decision.decision_id, final.version - 1) for _ in range(3)], return_exceptions=True)
    assert all(not isinstance(r, Exception) for r in same)
    assert len([t for t in (await one(rt)).history if t.to_status is DecisionStatus.APPROVED]) == 1


async def test_approval_is_revalidated_against_candidate_and_evidence(make):
    rt = await make()
    await seed(rt)
    await setup_roles(rt)
    decision = await one(rt)
    sql(rt, "UPDATE coordination_candidates SET status='rejected'")
    with pytest.raises(PolicyBlocked):
        await rt.decisions.approve(A("alice"), decision.decision_id, decision.version)
    sql(rt, "UPDATE coordination_candidates SET status='verified'")
    sql(rt, "UPDATE decisions SET evidence_json=?", json.dumps([{"event_id": str(decision.source_event_id), "quote": "tidak pernah ditulis"}]))
    with pytest.raises(PolicyBlocked):
        await rt.decisions.approve(A("alice"), decision.decision_id, decision.version)
    assert (await one(rt)).status is DecisionStatus.PROPOSED
    audit = await rt.decision_store.list_audit("ws-a", subject_id=decision.decision_id)
    assert [r.outcome for r in audit if r.action == "decision.approved"] == ["blocked", "blocked"]


async def test_execution_happy_path_is_authorized_persisted_and_idempotent(make):
    rt = await make()
    await seed(rt)
    decision = await approved(rt)
    for who in ("alice", "vic", "pat", "mallory", ""):
        with pytest.raises(AuthorizationDenied):
            await rt.executor.execute(A(who), decision.decision_id)
    assert (await one(rt)).status is DecisionStatus.APPROVED and rt.ledger.list_items("ws-a") == []
    report = await rt.executor.execute(A("bob"), decision.decision_id)
    assert report.outcome == "succeeded" and report.decision.status is DecisionStatus.EXECUTED
    assert report.decision.executed_by == "bob" and report.decision.approved_by == "alice"
    [item] = rt.ledger.list_items("ws-a")
    assert item["execution_key"] == f"exec:{decision.decision_id}" and item["decision_id"] == decision.decision_id
    assert json.loads(item["evidence_json"])[0]["event_id"] == str(decision.source_event_id)
    again = await rt.executor.execute(A("bob"), decision.decision_id)
    assert again.outcome == "already_executed" and len(rt.ledger.list_items("ws-a")) == 1
    [attempt] = await rt.executor.attempts(A("vic"), decision.decision_id)
    assert attempt.status is ExecutionStatus.SUCCEEDED and attempt.actor_id == "bob"


async def test_execution_requires_approval_and_workspace_match(make):
    rt = await make()
    await seed(rt)
    await seed(rt, workspace="ws-b")
    await setup_roles(rt)
    await setup_roles(rt, "ws-b")
    decision = await one(rt)
    with pytest.raises(InvalidTransition):
        await rt.executor.execute(A("bob"), decision.decision_id)
    await rt.decisions.approve(A("alice"), decision.decision_id, decision.version)
    with pytest.raises(DecisionNotFound):
        await rt.executor.execute(A("bob", "ws-b"), decision.decision_id)
    with pytest.raises(AuthorizationDenied):
        await rt.executor.execute(A("bob", "ws-c"), decision.decision_id)
    assert rt.ledger.list_items("ws-a") == [] and rt.ledger.list_items("ws-b") == []


async def test_system_actor_cannot_execute_human_approved_decisions(make):
    rt = await make()
    await seed(rt)
    decision = await approved(rt)
    with pytest.raises(AuthorizationDenied):
        await rt.executor.execute(Actor.system("ws-a", "autonomy"), decision.decision_id)
    assert (await one(rt)).status is DecisionStatus.APPROVED


@pytest.mark.parametrize("breakage", ["candidate", "evidence", "approver"])
async def test_approved_decision_cannot_execute_after_conditions_break(make, breakage):
    rt = await make()
    await seed(rt)
    decision = await approved(rt)
    if breakage == "candidate":
        sql(rt, "UPDATE coordination_candidates SET status='rejected'")
    elif breakage == "evidence":
        sql(rt, "UPDATE decisions SET evidence_json=?", json.dumps([{"event_id": str(decision.source_event_id), "quote": "palsu"}]))
    else:
        await rt.access.revoke(A("root"), "alice", Role.APPROVER)
    with pytest.raises(RevalidationFailed):
        await rt.executor.execute(A("bob"), decision.decision_id)
    failed = await one(rt)
    assert failed.status is DecisionStatus.FAILED and "revalidation failed" in failed.history[-1].reason
    assert rt.ledger.list_items("ws-a") == [] and await rt.executor.attempts(A("vic"), decision.decision_id) == []


async def test_failure_is_inspectable_then_retry_reuses_the_execution_key(make, monkeypatch):
    monkeypatch.setitem(ACTION_FOR_KIND, CandidateKind.TASK, "ext.local")
    adapter = Recording(fail_first=1)
    rt = await make(extra_actions=[(ActionSpec("ext.local"), adapter)])
    await seed(rt)
    decision = await approved(rt)
    first = await rt.executor.execute(A("bob"), decision.decision_id)
    assert first.outcome == "failed" and first.decision.status is DecisionStatus.FAILED
    assert "RuntimeError: boom" in first.execution.last_error
    retry = await rt.decisions.approve(A("alice"), decision.decision_id, first.decision.version, "retry")
    second = await rt.executor.execute(A("bob"), decision.decision_id)
    assert retry.status is DecisionStatus.APPROVED and second.outcome == "succeeded"
    assert second.decision.status is DecisionStatus.EXECUTED
    assert [r.execution_key for r in adapter.requests] == [f"exec:{decision.decision_id}"] * 2
    attempts = await rt.executor.attempts(A("vic"), decision.decision_id)
    assert [(a.attempt, a.status) for a in attempts] == [(1, ExecutionStatus.FAILED), (2, ExecutionStatus.SUCCEEDED)]


async def test_failed_decision_can_be_cancelled(make, monkeypatch):
    monkeypatch.setitem(ACTION_FOR_KIND, CandidateKind.TASK, "ext.local")
    rt = await make(extra_actions=[(ActionSpec("ext.local"), Recording(fail_first=5))])
    await seed(rt)
    decision = await approved(rt)
    failed = await rt.executor.execute(A("bob"), decision.decision_id)
    cancelled = await rt.decisions.cancel(A("alice"), decision.decision_id, failed.decision.version)
    assert cancelled.status is DecisionStatus.CANCELLED
    with pytest.raises(InvalidTransition):
        await rt.executor.execute(A("bob"), decision.decision_id)


async def test_timeout_is_not_reported_as_success(make, monkeypatch):
    monkeypatch.setitem(ACTION_FOR_KIND, CandidateKind.TASK, "ext.local")
    rt = await make(extra_actions=[(ActionSpec("ext.local"), Recording(delay=1.0))], execution_timeout_seconds=0.05)
    await seed(rt)
    decision = await approved(rt)
    report = await rt.executor.execute(A("bob"), decision.decision_id)
    assert report.outcome == "timed_out" and report.decision.status is DecisionStatus.FAILED
    assert report.execution.status is ExecutionStatus.TIMED_OUT and "unknown" in report.execution.last_error


async def test_unconfirmed_adapter_result_is_not_success(make, monkeypatch):
    monkeypatch.setitem(ACTION_FOR_KIND, CandidateKind.TASK, "ext.local")
    rt = await make(extra_actions=[(ActionSpec("ext.local"), Recording(confirm=False))])
    await seed(rt)
    decision = await approved(rt)
    report = await rt.executor.execute(A("bob"), decision.decision_id)
    assert report.outcome == "failed" and report.decision.status is DecisionStatus.FAILED
    assert "did not confirm" in report.execution.last_error


async def test_concurrent_execution_produces_one_side_effect(make, monkeypatch):
    monkeypatch.setitem(ACTION_FOR_KIND, CandidateKind.TASK, "ext.local")
    gate = asyncio.Event()
    adapter = Recording(gate=gate)
    rt = await make(extra_actions=[(ActionSpec("ext.local"), adapter)])
    await seed(rt)
    decision = await approved(rt)
    first = asyncio.create_task(rt.executor.execute(A("bob"), decision.decision_id))
    await adapter.started.wait()
    with pytest.raises(ExecutionInProgress):
        await rt.executor.execute(A("bob"), decision.decision_id)
    gate.set()
    assert (await first).outcome == "succeeded"
    assert len(adapter.requests) == 1


async def test_crashed_execution_recovers_after_lease_expiry(make):
    clock = Clock(BASE + timedelta(minutes=1))
    rt = await make(clock=clock)
    await seed(rt)
    decision = await approved(rt)
    await rt.decision_store.claim_execution("ws-a", decision.decision_id, A("bob"), Permission.EXECUTE, 60, clock())
    with pytest.raises(ExecutionInProgress):
        await rt.executor.execute(A("bob"), decision.decision_id)
    clock.advance(seconds=120)
    report = await rt.executor.execute(A("bob"), decision.decision_id)
    assert report.outcome == "succeeded" and len(rt.ledger.list_items("ws-a")) == 1
    attempts = await rt.executor.attempts(A("vic"), decision.decision_id)
    assert [a.attempt for a in attempts] == [1, 2]


async def test_high_impact_action_requires_human_approval_even_with_perfect_score(make, monkeypatch):
    monkeypatch.setitem(ACTION_FOR_KIND, CandidateKind.TASK, "ext.notify")
    adapter = Recording()
    spec = ActionSpec("ext.notify", ActionImpact.HIGH, external=True, reversible=False)
    rt = await make(providers=[CalibratedProvider()], extra_actions=[(spec, adapter)],
                    policy_auto_action_types="ext.notify", policy_calibrated_providers="calibrated")
    await seed(rt, "catat pengumuman")
    decision = await one(rt)
    assert decision.status is DecisionStatus.PROPOSED and decision.policy_outcome is PolicyOutcome.REQUIRES_REVIEW
    summary = await rt.executor.run_autonomous("ws-a")
    assert (summary.executed, summary.failed) == (0, 0) and adapter.requests == []
    await setup_roles(rt)
    await rt.decisions.approve(A("alice"), decision.decision_id, decision.version)
    assert (await rt.executor.run_autonomous("ws-a")).executed == 0 and adapter.requests == []
    assert (await rt.executor.execute(A("bob"), decision.decision_id)).outcome == "succeeded"
    assert len(adapter.requests) == 1


async def test_autonomous_execution_only_for_policy_allowed_decisions(make):
    rt = await make(providers=[CalibratedProvider()], **AUTO)
    await seed(rt, "catat tugas satu", sid="a1")
    await seed(rt, "catat rendah dua", sid="a2", minutes=1)
    await setup_roles(rt)
    auto, manual = sorted(await decisions(rt), key=lambda d: "rendah" in d.description)
    assert auto.status is DecisionStatus.APPROVED and auto.approved_by == "system:policy"
    assert manual.status is DecisionStatus.PROPOSED
    await rt.decisions.approve(A("alice"), manual.decision_id, manual.version)
    assert rt.ledger.list_items("ws-a") == []
    summary = await rt.executor.run_autonomous("ws-a")
    assert (summary.executed, summary.failed) == (1, 0)
    states = {d.decision_id: d for d in await decisions(rt)}
    assert states[auto.decision_id].status is DecisionStatus.EXECUTED and states[auto.decision_id].executed_by == "system:autonomy"
    assert states[manual.decision_id].status is DecisionStatus.APPROVED
    again = await rt.executor.run_autonomous("ws-a")
    assert (again.executed, again.failed) == (0, 0) and len(rt.ledger.list_items("ws-a")) == 1


async def test_autonomous_execution_stops_when_policy_eligibility_is_withdrawn(make):
    rt = await make(providers=[CalibratedProvider()], **AUTO)
    await seed(rt, "catat tugas satu")
    decision = await one(rt)
    assert decision.status is DecisionStatus.APPROVED
    sql(rt, "UPDATE coordination_candidates SET status='needs_review'")
    summary = await rt.executor.run_autonomous("ws-a")
    assert (summary.executed, summary.failed) == (0, 1)
    failed = await one(rt)
    assert failed.status is DecisionStatus.FAILED and "policy_no_longer_auto_eligible" in failed.history[-1].reason
    assert rt.ledger.list_items("ws-a") == []


async def test_decisions_expire_and_expired_approvals_do_not_execute(make):
    clock = Clock(BASE + timedelta(minutes=1))
    rt = await make(clock=clock)
    await seed(rt)
    await seed(rt, SECOND_TASK, sid="e2", minutes=1)
    await setup_roles(rt)
    first, second = sorted(await decisions(rt), key=lambda d: d.description)
    await rt.decisions.approve(A("alice"), first.decision_id, first.version)
    clock.advance(hours=169)
    with pytest.raises(RevalidationFailed):
        await rt.executor.execute(A("bob"), first.decision_id)
    assert (await rt.decision_store.get_decision("ws-a", first.decision_id)).status is DecisionStatus.EXPIRED
    assert (await rt.decision_store.get_decision("ws-a", second.decision_id)).status is DecisionStatus.EXPIRED
    assert await rt.decisions.expire_due("ws-a") == []
    with pytest.raises(InvalidTransition):
        await rt.decisions.approve(A("alice"), second.decision_id, second.version + 1)
    assert rt.ledger.list_items("ws-a") == []


def msg_kwargs(name="u2"):
    return {"sender": {"id": name, "display_name": name}}


async def active(rt, workspace="ws-a"):
    items = await rt.followup_store.list(workspace, status=FollowUpStatus.SUGGESTED)
    return {item.kind: item for item in items}


async def test_followups_cover_deadlines_with_dedup_resolution_and_no_side_effects(make):
    rt = await make()
    await seed(rt)
    decision = await one(rt)
    events_before = len(await rt.store.list_events("ws-a"))
    assert (await rt.followups.evaluate("ws-a", BASE + timedelta(hours=1))).active == 0
    near = BASE.replace(day=2, hour=12)
    first = await rt.followups.evaluate("ws-a", near)
    assert first.created == 2
    items = await active(rt)
    assert set(items) == {FollowUpKind.APPROACHING_DEADLINE, FollowUpKind.DECISION_AWAITING_REVIEW}
    approaching = items[FollowUpKind.APPROACHING_DEADLINE]
    assert approaching.decision_id == decision.decision_id and approaching.source_event_id == decision.source_event_id
    assert approaching.evidence == decision.evidence and approaching.context["due_at"].startswith("2026-01-02T23:59:59")
    assert approaching.reason and approaching.status is FollowUpStatus.SUGGESTED
    assert (await rt.followups.evaluate("ws-a", near)).created == 0
    late = BASE.replace(day=3, hour=12)
    second = await rt.followups.evaluate("ws-a", late)
    assert (second.created, second.resolved) == (1, 1)
    assert FollowUpKind.OVERDUE_TASK in await active(rt)
    await seed(rt, "sudah selesai", sid="e2", minutes=30, **msg_kwargs())
    third = await rt.followups.evaluate("ws-a", late)
    assert FollowUpKind.OVERDUE_TASK not in await active(rt) and third.resolved >= 1
    assert len(await rt.store.list_events("ws-a")) == events_before + 1
    assert rt.ledger.list_items("ws-a") == [] and len(await decisions(rt)) == 1
    assert (await one(rt)).status is DecisionStatus.PROPOSED


async def test_followups_for_unresolved_commitment_question_and_blocked_work(make):
    rt = await make()
    await seed(rt, "Saya akan kirim laporan.", sid="c1")
    await seed(rt, "Apakah laporan bulanan sudah dikirim ke klien?", sid="q1", minutes=1)
    await seed(rt, "Kami terblokir menunggu akses server.", sid="r1", minutes=2)
    soon = BASE + timedelta(hours=2)
    await rt.followups.evaluate("ws-a", soon)
    assert set(await active(rt)) == {FollowUpKind.BLOCKED_WORK}
    day = BASE + timedelta(hours=26)
    await rt.followups.evaluate("ws-a", day)
    kinds = set(await active(rt))
    assert {FollowUpKind.UNRESOLVED_COMMITMENT, FollowUpKind.UNANSWERED_QUESTION, FollowUpKind.BLOCKED_WORK,
            FollowUpKind.DECISION_AWAITING_REVIEW} <= kinds
    await seed(rt, "Sudah kemarin.", sid="a1", minutes=40, **msg_kwargs())
    outcome = await rt.followups.evaluate("ws-a", day)
    assert FollowUpKind.UNANSWERED_QUESTION not in await active(rt) and outcome.resolved >= 1
    keys = [i.condition_key for i in await rt.followup_store.list("ws-a")]
    assert len(keys) == len(set(keys))


async def test_followup_listing_requires_permission_and_is_workspace_scoped(make):
    rt = await make()
    await seed(rt, "Saya akan kirim laporan.", sid="c1")
    await seed(rt, "Saya akan kirim laporan.", sid="c1", workspace="ws-b")
    await setup_roles(rt)
    await rt.followups.evaluate("ws-a", BASE + timedelta(hours=26))
    await rt.followups.evaluate("ws-b", BASE + timedelta(hours=26))
    with pytest.raises(AuthorizationDenied):
        await rt.followups.list(A("mallory"))
    assert {i.workspace_id for i in await rt.followups.list(A("vic"))} == {"ws-a"}


async def test_full_workflow_is_audited_and_replay_cannot_repeat_the_side_effect(make):
    rt = await make()
    event_id = await seed(rt)
    decision = await approved(rt)
    with pytest.raises(AuthorizationDenied):
        await rt.executor.execute(A("mallory"), decision.decision_id)
    await rt.executor.execute(A("bob"), decision.decision_id)
    await rt.replay.replay_event("ws-a", event_id)
    await rt.drain()
    await rt.decisions.register_candidates("ws-a")
    assert len(rt.ledger.list_items("ws-a")) == 1 and len(await decisions(rt)) == 1
    final = await one(rt)
    assert final.status is DecisionStatus.EXECUTED
    trail = [(r.action, r.actor_id, r.outcome) for r in await rt.decisions.audit(A("vic"), decision.decision_id)]
    assert trail[:2] == [("decision.proposed", "system:registry", "ok"), ("decision.approved", "alice", "ok")]
    assert ("execution.started", "bob", "ok") in trail and ("decision.executed", "bob", "ok") in trail
    assert ("execution.request", "mallory", "denied") in trail
    stored = (await rt.store.get_many("ws-a", [event_id]))[event_id]
    assert stored.event.content == TASK and final.evidence[0].quote in stored.event.content
    [evaluation_a, evaluation_b] = [e["stage"] for e in await rt.decision_store.list_evaluations("ws-a", decision.candidate_id)]
    assert (evaluation_a, evaluation_b) == ("intake", "execution")


async def test_cli_stage3_workflow(tmp_path, monkeypatch, capsys):
    from shadow_chief_of_staff.apps.cli import main

    monkeypatch.setenv("SCOS_DATABASE_PATH", str(tmp_path / "cli.db"))
    monkeypatch.setenv("SCOS_AUTH_SECRET", "c" * 32)
    line = json.dumps(raw_payload(source_event_id="a", content=TASK, thread_id="t", occurred_at=BASE.isoformat()))
    monkeypatch.setattr("sys.stdin", io.StringIO(line + "\n"))

    async def cli(*argv):
        code = await asyncio.to_thread(main, list(argv))
        return code, [json.loads(x) for x in capsys.readouterr().out.splitlines() if x.strip()]

    async def token(name, workspace="ws-a"):
        return (await cli("auth", "issue", "--workspace", workspace, "--actor", name))[1][0]["token"]

    assert (await cli("ingest"))[0] == 0
    assert (await cli("access", "bootstrap", "--workspace", "ws-a", "--admin", "root"))[1] == [{"bootstrapped": True}]
    root, alice, bob = await token("root"), await token("alice"), await token("bob")
    await cli("access", "grant", "--workspace", "ws-a", "--token", root, "--target", "alice", "--role", "approver")
    await cli("access", "grant", "--workspace", "ws-a", "--token", root, "--target", "bob", "--role", "executor")
    code, [row] = await cli("decisions", "list", "--workspace", "ws-a", "--token", alice)
    assert code == 0 and row["status"] == "proposed"
    code, rows = await cli("decisions", "approve", "--workspace", "ws-a", "--token", bob, "--decision-id", row["decision_id"], "--version", "1")
    assert code == 1 and "error" in rows[0]
    code, rows = await cli("decisions", "list", "--workspace", "ws-a", "--token", "forged.token")
    assert code == 1 and rows == [{"error": "invalid credential"}]
    code, rows = await cli("decisions", "list", "--workspace", "ws-b", "--token", alice)
    assert code == 1 and rows == [{"error": "invalid credential"}]
    code, [approved_row] = await cli("decisions", "approve", "--workspace", "ws-a", "--token", alice, "--decision-id", row["decision_id"], "--version", "1")
    assert approved_row["status"] == "approved" and approved_row["approved_by"] == "alice"
    code, [executed] = await cli("decisions", "execute", "--workspace", "ws-a", "--token", bob, "--decision-id", row["decision_id"])
    assert executed["outcome"] == "succeeded" and executed["status"] == "executed"
    code, audit = await cli("decisions", "audit", "--workspace", "ws-a", "--token", alice, "--decision-id", row["decision_id"])
    assert [r["action"] for r in audit if r["outcome"] == "ok"][-1] == "decision.executed"
    code, [summary] = await cli("followups", "evaluate", "--workspace", "ws-a")
    assert code == 0 and "created" in summary
