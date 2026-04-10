import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import pytest

from shadow_chief_of_staff.application.extraction import RuleBasedExtractor, complexity_of
from shadow_chief_of_staff.application.noise import classify
from shadow_chief_of_staff.application.routing import ModelRouter, NoEligibleProvider
from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.application.verification import verify
from shadow_chief_of_staff.core.errors import EventNotFound
from shadow_chief_of_staff.core.events import ProcessingStatus
from shadow_chief_of_staff.core.intelligence import (
    CandidateDraft,
    CandidateKind,
    CandidateStatus,
    Complexity,
    EvidenceBasis,
    ExtractionRequest,
    FilterVerdict,
    NoiseReason,
    RoutingConstraints,
    TaskType,
    UncertaintyFlag,
    VerificationReason,
)
from shadow_chief_of_staff.integrations.webhook import WebhookAdapter

from conftest import Recorder, raw_payload

BASE = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
adapter = WebhookAdapter()


def msg(source_id: str, minutes: float, content: str | None = "halo semua", **overrides):
    return raw_payload(
        source_event_id=source_id, occurred_at=(BASE + timedelta(minutes=minutes)).isoformat(), content=content,
        thread_id="t", **overrides,
    )


def event_of(source_id="x", minutes=0, content="halo semua", **overrides):
    return adapter.normalize(msg(source_id, minutes, content, **overrides))


class FakeProvider:
    def __init__(self, name="fake", deterministic=False, max_complexity=Complexity.HIGH, up=True, drafts=None):
        self.name = name
        self.deterministic = deterministic
        self.task_types = frozenset({TaskType.EXTRACTION})
        self.max_complexity = max_complexity
        self.up = up
        self.drafts = drafts
        self.calls = 0
        self.fail = False

    async def available(self) -> bool:
        return self.up

    async def extract(self, request: ExtractionRequest) -> list[dict[str, Any]]:
        self.calls += 1
        if self.fail:
            raise RuntimeError("provider down")
        return self.drafts(request) if self.drafts else []


@pytest.fixture
async def rt(settings):
    runtime = build_runtime(settings)
    await runtime.start()
    yield runtime
    await runtime.shutdown()


async def feed(runtime, *payloads):
    out = []
    for payload in payloads:
        out.append(await runtime.ingestion.ingest_raw("webhook", payload))
    await runtime.drain()
    return out


async def candidates(runtime, workspace="ws-a", **filters):
    return await runtime.intelligence_store.list_candidates(workspace, **filters)


async def result_of(runtime, event_id, workspace="ws-a"):
    return await runtime.intelligence_store.get_result(workspace, event_id)


def direct_draft(event, kind="task", quote=None, **extra):
    return {
        "kind": kind, "summary": quote or event.content, "source_event_id": event.event_id,
        "evidence": [{"event_id": event.event_id, "quote": quote or event.content}],
        "basis": "direct", "score": 0.8, **extra,
    }


@pytest.mark.parametrize(
    "content,reason",
    [("   ", NoiseReason.EMPTY_CONTENT), ("ok", NoiseReason.ACKNOWLEDGEMENT_ONLY), ("Terima kasih!", NoiseReason.ACKNOWLEDGEMENT_ONLY),
     ("..", NoiseReason.LOW_INFORMATION), ("👍", NoiseReason.LOW_INFORMATION)],
)
def test_content_noise_is_filtered_with_reason(content, reason):
    result = classify(event_of(content=content), ())
    assert (result.verdict, result.reason) == (FilterVerdict.FILTERED, reason)


def test_structural_noise_types_are_filtered():
    deleted = classify(event_of(event_type="message_deleted", content=None), ())
    reaction = classify(event_of(event_type="reaction_added", content=None), ())
    inline_missing = classify(event_of(content=None, payload_ref="s3://x"), ())
    assert deleted.reason is NoiseReason.MESSAGE_DELETED
    assert reaction.reason is NoiseReason.REACTION_EVENT
    assert inline_missing.reason is NoiseReason.NO_INLINE_CONTENT


@pytest.mark.parametrize(
    "content",
    ["ok saya akan kirim laporan besok", "oke tolong cek ini", "sudah ada risiko keterlambatan", "kita pakai opsi B", "kapan deadline-nya?", "Rapat selesai tadi sore"],
)
def test_meaningful_content_is_never_filtered(content):
    assert classify(event_of(content=content), ()).verdict is FilterVerdict.RELEVANT


def test_acknowledgement_replying_to_something_is_kept():
    reply = event_of(content="oke", attributes={"reply_to": "root"})
    assert classify(reply, ()).verdict is FilterVerdict.RELEVANT


def test_duplicate_content_requires_same_sender():
    first = event_of("a", 0, "laporan mingguan sudah dikirim")
    same = event_of("b", 1, "Laporan  mingguan sudah dikirim")
    other = event_of("c", 1, "laporan mingguan sudah dikirim", sender={"id": "u2"})
    dup = classify(same, (first,))
    assert (dup.reason, dup.matched_event_id) == (NoiseReason.DUPLICATE_CONTENT, first.event_id)
    assert classify(other, (first,)).verdict is FilterVerdict.RELEVANT


async def test_filtered_events_stay_stored_with_reason_and_untouched(rt):
    [noise, dup_a, dup_b] = await feed(rt, msg("n", 1, "ok"), msg("d1", 2, "update status minggu ini aman"), msg("d2", 3, "update status minggu ini aman"))
    stored = await rt.store.get("ws-a", noise.event_id)
    assert stored.event.content == "ok" and stored.status is ProcessingStatus.PROCESSED
    result = await result_of(rt, noise.event_id)
    assert (result.verdict, result.filter_reason) == (FilterVerdict.FILTERED, NoiseReason.ACKNOWLEDGEMENT_ONLY)
    assert result.routing is None and result.candidate_ids == ()
    dup = await result_of(rt, dup_b.event_id)
    assert dup.filter_reason is NoiseReason.DUPLICATE_CONTENT and str(dup_a.event_id) in dup.filter_detail
    assert (await result_of(rt, dup_a.event_id)).verdict is FilterVerdict.RELEVANT
    assert len(await rt.store.list_events("ws-a")) == 3


async def test_task_with_owner_and_deadline_is_verified(rt):
    [r] = await feed(rt, msg("t1", 1, "@budi tolong kirim laporan sebelum jumat."))
    [c] = await candidates(rt, event_id=r.event_id)
    assert (c.draft.kind, c.status) == (CandidateKind.TASK, CandidateStatus.VERIFIED)
    assert c.draft.owner == "budi" and c.draft.due_text is not None
    assert c.draft.evidence[0].event_id == r.event_id and c.deterministic and c.provider == "rule_based"


async def test_task_missing_owner_and_deadline_needs_review(rt):
    [r] = await feed(rt, msg("t1", 1, "Tolong cek dokumen kontrak."))
    [c] = await candidates(rt, event_id=r.event_id)
    assert c.status is CandidateStatus.NEEDS_REVIEW
    assert set(c.draft.uncertainty) == {UncertaintyFlag.MISSING_OWNER, UncertaintyFlag.MISSING_DEADLINE}
    assert c.reasons[0].reason is VerificationReason.UNCERTAINTY_FLAGS


async def test_commitment_uses_sender_as_owner(rt):
    [r] = await feed(rt, msg("c1", 1, "Saya akan selesaikan desain besok.", sender={"id": "dina"}))
    [c] = await candidates(rt, event_id=r.event_id)
    assert (c.draft.kind, c.draft.owner, c.draft.due_text, c.status) == (CandidateKind.COMMITMENT, "dina", "besok", CandidateStatus.VERIFIED)


async def test_risk_decision_and_question_candidates(rt):
    [r] = await feed(rt, msg("m1", 1, "Pengiriman terblokir karena vendor. Kita putuskan pakai vendor B. Siapa yang menghubungi vendor lama?"))
    by_kind = {c.draft.kind: c for c in await candidates(rt, event_id=r.event_id)}
    assert set(by_kind) == {CandidateKind.RISK, CandidateKind.DECISION, CandidateKind.FOLLOW_UP_QUESTION}
    assert by_kind[CandidateKind.RISK].draft.severity.value == "high"
    assert all(c.draft.basis.value == "direct" for c in by_kind.values())


async def test_acknowledgement_reply_yields_inferred_commitment_with_two_evidence_events(rt):
    [root, reply] = await feed(rt, msg("root", 1, "Tolong siapkan slide presentasi."), msg("r", 2, "siap", attributes={"reply_to": "root"}, sender={"id": "andi"}))
    [c] = await candidates(rt, event_id=reply.event_id)
    assert c.draft.basis.value == "inferred" and c.status is CandidateStatus.NEEDS_REVIEW
    assert {span.event_id for span in c.draft.evidence} == {root.event_id, reply.event_id}
    assert c.draft.owner == "andi"
    assert VerificationReason.INFERRED_BASIS in {r.reason for r in c.reasons}


async def test_ack_reply_to_non_task_yields_nothing(rt):
    [root, reply] = await feed(rt, msg("root", 1, "Cuaca bagus hari ini"), msg("r", 2, "siap", attributes={"reply_to": "root"}))
    assert await candidates(rt, event_id=reply.event_id) == []
    assert (await result_of(rt, reply.event_id)).verdict is FilterVerdict.RELEVANT


async def test_hedge_and_negation_are_explicit_uncertainty(rt):
    [r] = await feed(rt, msg("h", 1, "Mungkin saya akan kerjakan besok, tapi tidak jadi kalau vendor batal."))
    [c] = await candidates(rt, event_id=r.event_id)
    assert {UncertaintyFlag.HEDGED_LANGUAGE, UncertaintyFlag.CONFLICTING_EVIDENCE} <= set(c.draft.uncertainty)
    assert c.status is CandidateStatus.NEEDS_REVIEW


async def test_ambiguous_deadline_is_flagged_not_guessed(rt):
    [r] = await feed(rt, msg("a", 1, "@sari tolong kirim besok atau jumat."))
    [c] = await candidates(rt, event_id=r.event_id)
    assert UncertaintyFlag.AMBIGUOUS_DEADLINE in c.draft.uncertainty and c.draft.due_text is None


async def test_extraction_text_without_cues_yields_no_candidates(rt):
    [r] = await feed(rt, msg("n", 1, "Rapat kemarin berjalan lancar dan menyenangkan"))
    assert await candidates(rt, event_id=r.event_id) == []
    assert (await result_of(rt, r.event_id)).verdict is FilterVerdict.RELEVANT


def known(*events):
    return {e.event_id: e for e in events}


def test_verifier_accepts_direct_quote_and_normalizes_whitespace():
    e = event_of("a", 0, "Tolong   kirim LAPORAN sekarang")
    draft = CandidateDraft.model_validate(direct_draft(e, quote="tolong kirim laporan", owner="x", due_text="sekarang"))
    assert verify("ws-a", draft, known(e), "p", True).status is CandidateStatus.VERIFIED


def test_verifier_rejects_unknown_source_and_fabricated_quote():
    e = event_of("a", 0, "Tolong kirim laporan")
    ghost = CandidateDraft.model_validate({**direct_draft(e, owner="x", due_text="y"), "source_event_id": uuid4(),
                                           "evidence": [{"event_id": e.event_id, "quote": "Tolong kirim laporan"}]})
    assert {r.reason for r in verify("ws-a", ghost, known(e), "p", True).reasons} >= {
        VerificationReason.SOURCE_EVENT_NOT_FOUND, VerificationReason.SOURCE_NOT_IN_EVIDENCE}
    fake = CandidateDraft.model_validate(direct_draft(e, quote="Tolong kirim laporan", owner="x", due_text="y"))
    fake = fake.model_copy(update={"evidence": [fake.evidence[0].model_copy(update={"quote": "kirim uang ke rekening"})]})
    result = verify("ws-a", fake, known(e), "p", True)
    assert result.status is CandidateStatus.REJECTED
    assert result.reasons[0].reason is VerificationReason.QUOTE_NOT_IN_EVENT


def test_verifier_rejects_evidence_from_another_conversation_and_direct_multi_event():
    a = event_of("a", 0, "Tolong kirim laporan")
    other_thread = adapter.normalize({**msg("b", 1, "pesan lain"), "thread_id": "other"})
    draft = CandidateDraft.model_validate({**direct_draft(a, owner="x", due_text="y"), "basis": "inferred",
                                           "evidence": [{"event_id": a.event_id, "quote": "Tolong kirim"}, {"event_id": other_thread.event_id, "quote": "pesan lain"}]})
    result = verify("ws-a", draft, known(a, other_thread), "p", True)
    assert VerificationReason.EVIDENCE_OUTSIDE_CONVERSATION in {r.reason for r in result.reasons}
    direct = draft.model_copy(update={"basis": EvidenceBasis.DIRECT})
    assert VerificationReason.DIRECT_BASIS_USES_OTHER_EVENT in {r.reason for r in verify("ws-a", direct, known(a, other_thread), "p", True).reasons}


def test_verifier_rejects_events_that_belong_to_another_workspace():
    foreign = event_of("a", 0, "Tolong kirim laporan", workspace_id="ws-b")
    draft = CandidateDraft.model_validate(direct_draft(foreign, owner="x", due_text="y"))
    result = verify("ws-a", draft, known(foreign), "p", True)
    assert result.status is CandidateStatus.REJECTED
    assert VerificationReason.SOURCE_EVENT_NOT_FOUND in {r.reason for r in result.reasons}


def test_low_score_needs_review_and_ids_are_deterministic():
    e = event_of("a", 0, "Kapan rilis berikutnya?")
    draft = CandidateDraft.model_validate({**direct_draft(e, kind="follow_up_question"), "score": 0.2})
    first, second = verify("ws-a", draft, known(e), "p", True), verify("ws-a", draft, known(e), "p", True)
    assert first.status is CandidateStatus.NEEDS_REVIEW and first.candidate_id == second.candidate_id
    assert verify("ws-a", draft, known(e), "other", True).candidate_id != first.candidate_id


@pytest.mark.parametrize(
    "mutation",
    [{"evidence": []}, {"kind": "commitment"}, {"owner": "x", "kind": "risk"}, {"severity": "high"}, {"score": 1.5}, {"summary": ""}, {"unknown": 1}],
)
def test_draft_contract_rejects_invalid_shapes(mutation):
    e = event_of("a", 0, "Tolong kirim laporan")
    with pytest.raises(Exception):
        CandidateDraft.model_validate({**direct_draft(e), **mutation})


async def test_provider_drafts_failing_contract_are_recorded_not_stored(settings):
    provider = FakeProvider(drafts=lambda r: [{"kind": "task"}, direct_draft(r.event, quote=r.event.content, owner="a", due_text="b")])
    runtime = build_runtime(settings, providers=[provider])
    await runtime.start()
    [r] = await feed(runtime, msg("x", 1, "Tolong kirim file ini sekarang"))
    result = await result_of(runtime, r.event_id)
    assert len(result.invalid_drafts) == 1 and len(result.candidate_ids) == 1
    assert result.routing.provider == "fake" and not result.routing.deterministic
    [c] = await candidates(runtime)
    assert c.provider == "fake" and not c.deterministic
    await runtime.shutdown()


async def test_provider_cannot_smuggle_cross_workspace_evidence(settings):
    foreign_id = {}

    def drafts(request):
        e = request.event
        return [{**direct_draft(e, owner="a", due_text="b"), "basis": "inferred",
                 "evidence": [{"event_id": e.event_id, "quote": e.content}, {"event_id": foreign_id["id"], "quote": "rahasia"}]}]

    provider = FakeProvider(drafts=drafts)
    runtime = build_runtime(settings, providers=[provider])
    await runtime.start()
    [other] = await feed(runtime, msg("secret", 1, "dokumen rahasia", workspace_id="ws-b"))
    foreign_id["id"] = other.event_id
    [r] = await feed(runtime, msg("mine", 2, "Tolong baca dokumen ini"))
    [c] = await candidates(runtime)
    assert c.status is CandidateStatus.REJECTED
    assert VerificationReason.EVIDENCE_EVENT_NOT_FOUND in {x.reason for x in c.reasons}
    assert await candidates(runtime, "ws-b") == []
    await runtime.shutdown()


def test_complexity_rules():
    short = ExtractionRequest(event=event_of(content="pendek"))
    medium = ExtractionRequest(event=event_of(content="x" * 300))
    large = ExtractionRequest(event=event_of(content="x" * 1600))
    assert [complexity_of(r) for r in (short, medium, large)] == [Complexity.LOW, Complexity.MEDIUM, Complexity.HIGH]


async def test_router_falls_back_to_rule_based_when_no_provider_configured():
    router = ModelRouter([RuleBasedExtractor()])
    decision, provider = await router.route(TaskType.EXTRACTION, Complexity.LOW)
    assert provider.name == "rule_based" and decision.fallback_used and decision.deterministic
    assert "no model provider configured" in decision.reasons


async def test_router_prefers_first_eligible_provider_in_order():
    first, second = FakeProvider("first"), FakeProvider("second")
    decision, provider = await ModelRouter([first, second, RuleBasedExtractor()]).route(TaskType.EXTRACTION, Complexity.LOW)
    assert provider is first and not decision.fallback_used


@pytest.mark.parametrize(
    "provider,constraints,complexity,expected",
    [
        (FakeProvider(up=False), RoutingConstraints(), Complexity.LOW, "unavailable"),
        (FakeProvider(max_complexity=Complexity.LOW), RoutingConstraints(), Complexity.MEDIUM, "max complexity"),
        (FakeProvider(), RoutingConstraints(require_deterministic=True), Complexity.LOW, "non-deterministic"),
        (FakeProvider(), RoutingConstraints(allowed_providers=("rule_based",)), Complexity.LOW, "not in allowed_providers"),
    ],
)
async def test_router_skips_ineligible_providers_and_records_why(provider, constraints, complexity, expected):
    decision, chosen = await ModelRouter([provider, RuleBasedExtractor()], constraints).route(TaskType.EXTRACTION, complexity)
    assert chosen.name == "rule_based" and decision.fallback_used
    assert any(expected in reason for reason in decision.reasons)


async def test_router_refuses_when_constraints_exclude_everything():
    with pytest.raises(NoEligibleProvider):
        await ModelRouter([RuleBasedExtractor()], RoutingConstraints(allowed_providers=("nothing",))).route(TaskType.EXTRACTION, Complexity.LOW)


async def test_pipeline_is_idempotent_and_replay_safe(rt):
    [r] = await feed(rt, msg("t1", 1, "@budi tolong kirim laporan sebelum jumat."))
    before = await candidates(rt)
    again = await rt.intelligence.process_event("ws-a", r.event_id)
    assert again.reused and again.candidate_ids == (await result_of(rt, r.event_id)).candidate_ids
    await feed(rt, msg("t1", 1, "@budi tolong kirim laporan sebelum jumat."))
    await rt.replay.replay_many("ws-a")
    await rt.drain()
    assert await candidates(rt) == before
    assert len(await rt.intelligence_store.list_results("ws-a")) == 1


async def test_provider_is_not_called_again_for_processed_events(settings):
    provider = FakeProvider(drafts=lambda r: [])
    runtime = build_runtime(settings, providers=[provider])
    await runtime.start()
    [r] = await feed(runtime, msg("x", 1, "Tolong kirim file ini"))
    await runtime.replay.replay_event("ws-a", r.event_id)
    await runtime.drain()
    assert provider.calls == 1
    await runtime.shutdown()


async def test_provider_failure_retries_dead_letters_and_recovers_without_derived_residue(settings):
    provider = FakeProvider(drafts=lambda r: [direct_draft(r.event, owner="a", due_text="b")])
    provider.fail = True
    runtime = build_runtime(settings, providers=[provider])
    await runtime.start()
    [r] = await feed(runtime, msg("x", 1, "Tolong kirim file ini sekarang"))
    stored = await runtime.store.get("ws-a", r.event_id)
    assert stored.status is ProcessingStatus.DEAD_LETTER and stored.attempts == 3
    assert provider.calls == 3
    assert await result_of(runtime, r.event_id) is None and await candidates(runtime) == []
    assert stored.event.content == "Tolong kirim file ini sekarang"
    provider.fail = False
    await runtime.replay.requeue_dead_letter("ws-a", r.event_id)
    await runtime.drain()
    assert (await runtime.store.get("ws-a", r.event_id)).status is ProcessingStatus.PROCESSED
    assert len(await candidates(runtime)) == 1
    await runtime.shutdown()


async def test_workspace_isolation_of_results_and_candidates(rt):
    [a, b] = await feed(rt, msg("t", 1, "@budi tolong kirim laporan sebelum jumat."), msg("t", 1, "@budi tolong kirim laporan sebelum jumat.", workspace_id="ws-b"))
    [ca], [cb] = await candidates(rt, "ws-a"), await candidates(rt, "ws-b")
    assert ca.candidate_id != cb.candidate_id and ca.workspace_id == "ws-a"
    assert await candidates(rt, "ws-c") == [] and await result_of(rt, a.event_id, "ws-b") is None
    with pytest.raises(EventNotFound):
        await rt.intelligence.process_event("ws-b", a.event_id)


async def test_process_workspace_catches_up_and_survives_restart(settings):
    first = build_runtime(settings, Recorder())
    await first.start()
    await feed(first, msg("a", 1, "Saya akan kirim laporan besok."), msg("b", 2, "ok"))
    assert await candidates(first) == []
    assert await first.intelligence.process_workspace("ws-a") == 2
    assert await first.intelligence.process_workspace("ws-a") == 0
    await first.shutdown()
    second = build_runtime(settings)
    assert [c.draft.kind for c in await candidates(second)] == [CandidateKind.COMMITMENT]
    assert len(await second.intelligence_store.list_results("ws-a", verdict=FilterVerdict.FILTERED)) == 1
    await second.shutdown()


async def test_routing_decision_is_persisted_for_audit(rt):
    [r] = await feed(rt, msg("t", 1, "Tolong cek dokumen kontrak."))
    routing = (await result_of(rt, r.event_id)).routing
    assert (routing.provider, routing.fallback_used, routing.deterministic, routing.complexity) == ("rule_based", True, True, Complexity.LOW)
    assert routing.reasons


async def test_cli_intel_commands(tmp_path, monkeypatch, capsys):
    import io, json
    from shadow_chief_of_staff.apps.cli import main

    monkeypatch.setenv("SCOS_DATABASE_PATH", str(tmp_path / "i.db"))
    lines = [json.dumps(msg("a", 1, "@budi tolong kirim laporan sebelum jumat.")), json.dumps(msg("b", 2, "ok"))]
    monkeypatch.setattr("sys.stdin", io.StringIO("\n".join(lines) + "\n"))
    assert await asyncio.to_thread(main, ["ingest"]) == 0
    capsys.readouterr()
    assert await asyncio.to_thread(main, ["intel", "run", "--workspace", "ws-a"]) == 0
    assert json.loads(capsys.readouterr().out)["processed"] == 0
    assert await asyncio.to_thread(main, ["intel", "candidates", "--workspace", "ws-a", "--status", "verified"]) == 0
    [row] = [json.loads(x) for x in capsys.readouterr().out.splitlines()]
    assert row["kind"] == "task" and row["basis"] == "direct"
    assert await asyncio.to_thread(main, ["intel", "results", "--workspace", "ws-a", "--verdict", "filtered"]) == 0
    [row] = [json.loads(x) for x in capsys.readouterr().out.splitlines()]
    assert row["filter_reason"] == "acknowledgement_only"
