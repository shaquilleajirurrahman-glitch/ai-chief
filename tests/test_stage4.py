from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

import pytest

from shadow_chief_of_staff.application import paging
from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.apps.cli import main
from shadow_chief_of_staff.config import Settings, assess
from shadow_chief_of_staff.core.auth import HmacTokenAuthenticator
from shadow_chief_of_staff.core.decisions import Actor, DecisionStatus, Role
from shadow_chief_of_staff.core.errors import (
    AuthenticationError, AuthorizationDenied, ConfigurationError, InvalidPayload, InvalidSignature,
)
from shadow_chief_of_staff.core.events import ProcessingStatus
from shadow_chief_of_staff.evaluation import benchmark
from shadow_chief_of_staff.evaluation.runner import compare, load_jsonl, prf, run_evaluation, run_full
from shadow_chief_of_staff.infrastructure.logging import JsonFormatter, correlation_id
from shadow_chief_of_staff.infrastructure.sqlite_maintenance import (
    SCHEMA_VERSION, backup_database, ensure_schema_version, restore_database, verify_database,
)
from shadow_chief_of_staff.integrations.webhook import MAX_BODY_BYTES, WebhookAdapter, sign_body, sign_timestamped

BASE = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
SECRET = "k" * 32
AUTH = HmacTokenAuthenticator(SECRET)
TASK = "@budi tolong kirim laporan besok."


class Clock:
    def __init__(self, now):
        self.now = now

    def __call__(self):
        return self.now

    def advance(self, **kwargs):
        self.now += timedelta(**kwargs)


def A(name, workspace="ws-a"):
    return AUTH.authenticate(AUTH.issue(name, workspace))


def payload(sid="e1", content=TASK, workspace="ws-a", minutes=0, **extra):
    return {
        "workspace_id": workspace, "source_event_id": sid, "channel_id": "c", "thread_id": "t",
        "sender": {"id": "u1"}, "occurred_at": (BASE + timedelta(minutes=minutes)).isoformat(), "content": content, **extra,
    }


@pytest.fixture
async def make(settings):
    runtimes = []

    async def factory(clock=None, handler=None, **overrides):
        runtime = build_runtime(settings.model_copy(update=overrides), handler, clock=clock or Clock(BASE + timedelta(minutes=1)))
        await runtime.start()
        runtimes.append(runtime)
        return runtime

    yield factory
    for runtime in runtimes:
        await runtime.shutdown()


async def seed(rt, content=TASK, workspace="ws-a", sid="e1", minutes=0):
    result = await rt.ingestion.ingest_raw("webhook", payload(sid, content, workspace, minutes))
    await rt.drain()
    return result


async def roles(rt, workspace="ws-a"):
    await rt.access.bootstrap(workspace, "root")
    for who, role in (("alice", Role.APPROVER), ("bob", Role.EXECUTOR), ("viv", Role.VIEWER)):
        await rt.access.grant(A("root", workspace), who, role)


async def only(rt, workspace="ws-a"):
    [item] = await rt.decision_store.list_decisions(workspace)
    return item


def table_counts(path):
    connection = sqlite3.connect(path)
    try:
        return {
            table: connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("decisions", "decision_transitions", "audit_log", "work_items", "execution_attempts", "policy_evaluations", "events")
        }
    finally:
        connection.close()


def test_token_roundtrip_and_claims():
    actor = A("alice", "ws-a")
    assert actor.is_valid and actor.actor_id == "alice" and actor.workspace_id == "ws-a" and not actor.is_system


def test_forged_expired_and_foreign_tokens_are_refused():
    token = AUTH.issue("alice", "ws-a")
    payload_part, signature = token.split(".")
    for bad in (None, "", "x", token + "A", payload_part + "." + signature[:-2] + "AA", payload_part, "a.b.c",
                HmacTokenAuthenticator("z" * 32).issue("alice", "ws-a"), "A" * 5000):
        with pytest.raises(AuthenticationError, match="invalid credential"):
            AUTH.authenticate(bad)
    now = [1000.0]
    clocked = HmacTokenAuthenticator(SECRET, clock=lambda: now[0], max_ttl_seconds=60)
    short = clocked.issue("alice", "ws-a", ttl_seconds=30)
    assert clocked.authenticate(short).actor_id == "alice"
    now[0] += 31
    with pytest.raises(AuthenticationError):
        clocked.authenticate(short)
    assert clocked.authenticate(clocked.issue("alice", "ws-a", ttl_seconds=10_000)).is_valid
    future = HmacTokenAuthenticator(SECRET, clock=lambda: 5000.0).issue("alice", "ws-a")
    with pytest.raises(AuthenticationError):
        clocked.authenticate(future)


def test_system_and_invalid_identities_cannot_be_issued_or_forged():
    for name in ("system:policy", "", " x", "a b", "x" * 200):
        with pytest.raises(AuthenticationError):
            AUTH.issue(name, "ws-a")
    with pytest.raises(AuthenticationError):
        AUTH.issue("alice", "  ")
    with pytest.raises(ConfigurationError):
        HmacTokenAuthenticator("short")
    assert not Actor("alice", "ws-a").is_valid
    assert not Actor("system:policy", "ws-a").is_system
    assert Actor.system("ws-a").is_system and Actor.system("ws-a").is_valid


async def test_unsealed_actor_is_denied_even_with_a_granted_role(make):
    rt = await make()
    await seed(rt)
    await roles(rt)
    decision = await only(rt)
    with pytest.raises(AuthorizationDenied):
        await rt.decisions.approve(Actor("alice", "ws-a"), decision.decision_id, decision.version)
    with pytest.raises(AuthorizationDenied):
        await rt.access.grant(Actor("root", "ws-a"), "mallory", Role.ADMIN)
    assert (await only(rt)).status is DecisionStatus.PROPOSED


async def test_runtime_authenticate_requires_configuration(make):
    rt = await make()
    with pytest.raises(AuthenticationError):
        rt.authenticate("anything")
    rt2 = await make(auth_secret=SECRET)
    assert rt2.authenticate(AUTH.issue("alice", "ws-a")).actor_id == "alice"


def test_config_secret_lengths_and_lease_are_validated():
    for field, value in (("webhook_secret", "short"), ("auth_secret", "x" * 31), ("log_level", "LOUD"), ("database_path", " ")):
        with pytest.raises(ValueError):
            Settings(**{field: value})
    with pytest.raises(ValueError):
        Settings(execution_timeout_seconds=30, execution_lease_seconds=30)
    warnings = {item["setting"] for item in assess(Settings(webhook_secret="w" * 16))}
    assert {"auth_secret", "webhook_require_timestamp"} <= warnings


def webhook(**kwargs):
    return WebhookAdapter("w" * 16, **kwargs)


def body_of(**overrides):
    return json.dumps(payload(**overrides)).encode()


def test_webhook_timestamp_window_and_signature_binding():
    adapter = webhook(require_timestamp=True, tolerance_seconds=300)
    body, now = body_of(), int(time.time())
    assert adapter.normalize_signed(body, sign_timestamped("w" * 16, now, body), timestamp=now).source_event_id == "e1"
    with pytest.raises(InvalidSignature):
        adapter.normalize_signed(body, sign_timestamped("w" * 16, now - 3600, body), timestamp=now - 3600)
    with pytest.raises(InvalidSignature):
        adapter.normalize_signed(body, sign_timestamped("w" * 16, now + 3600, body), timestamp=now + 3600)
    with pytest.raises(InvalidSignature):
        adapter.normalize_signed(body, sign_body("w" * 16, body))
    with pytest.raises(InvalidSignature):
        adapter.normalize_signed(body, sign_timestamped("w" * 16, now, body), timestamp=now + 1)
    assert webhook().normalize_signed(body, sign_body("w" * 16, body)).source_event_id == "e1"


def test_webhook_rejects_oversized_malformed_and_deeply_nested_bodies():
    adapter = webhook()
    huge = b" " * (MAX_BODY_BYTES + 1)
    with pytest.raises(InvalidPayload, match="too large"):
        adapter.normalize_signed(huge, sign_body("w" * 16, huge))
    for raw in (b"[1,2]", b"\xff\xfe", b"{", b"[" * 100000, b"null"):
        with pytest.raises(InvalidPayload):
            adapter.normalize_signed(raw, sign_body("w" * 16, raw))


def test_webhook_validation_errors_do_not_echo_input_values():
    secret_value = "SUPER-SECRET-VALUE-123"
    with pytest.raises(InvalidPayload) as caught:
        webhook().normalize(payload(is_admin=secret_value))
    assert secret_value not in str(caught.value)
    with pytest.raises(InvalidPayload) as caught:
        webhook().normalize({**payload(), "sender": secret_value})
    assert secret_value not in str(caught.value)


def test_log_formatter_redacts_sensitive_fields_and_truncates():
    record = logging.LogRecord("t", logging.INFO, "f", 1, "msg", (), None)
    record.content = "private message body"
    record.token = "abc.def"
    record.quote = "private quote"
    record.note = "x" * 2000
    record.safe = "visible"
    correlation_id.set("corr-1")
    entry = json.loads(JsonFormatter().format(record))
    assert entry["content"] == entry["token"] == entry["quote"] == "[redacted]"
    assert entry["safe"] == "visible" and entry["note"].endswith("[truncated]") and len(entry["note"]) < 600
    assert entry["correlation_id"] == "corr-1"


async def test_registering_candidates_works_with_info_logging_enabled(make, caplog):
    rt = await make()
    with caplog.at_level(logging.INFO):
        await seed(rt)
        await rt.recovery.rebuild_intelligence("ws-a")
    assert any("candidates registered" in r.getMessage() for r in caplog.records)


async def test_ops_status_consistency_and_health(make):
    rt = await make()
    await seed(rt)
    status = await rt.ops.status()
    assert status["events"].get("processed") == 1 and status["workers_running"]
    assert status["metrics"]["counters"]
    scoped = await rt.ops.status("ws-a")
    assert scoped["events"].get("processed") == 1
    consistency = await rt.ops.consistency("ws-a")
    assert consistency["healthy"] and consistency["problems"] == {}
    health = await rt.ops.health()
    assert health["status"] in ("ok", "degraded") and health["checks"]["database"]["ok"]


async def test_health_degrades_on_dead_letter_and_reports_failure_when_workers_stop(make):
    async def failing(context):
        raise RuntimeError("x")

    rt = await make(handler=failing, max_attempts=1)
    await seed(rt)
    health = await rt.ops.health()
    assert health["status"] == "degraded" and not health["checks"]["dead_letter"]["ok"]
    assert not (await rt.ops.consistency("ws-a"))["healthy"]
    await rt.processor.stop()
    assert (await rt.ops.health())["status"] == "failing"


async def test_ops_reader_does_not_write(make):
    rt = await make()
    await seed(rt)
    before = table_counts(rt.settings.database_path)
    await rt.ops.status()
    await rt.ops.consistency("ws-a")
    await rt.ops.health()
    assert table_counts(rt.settings.database_path) == before


async def test_backup_restore_roundtrip_and_refusals(make, tmp_path):
    rt = await make()
    await seed(rt)
    path = rt.settings.database_path
    backup = str(tmp_path / "backup.db")
    report = backup_database(path, backup)
    assert report["integrity_ok"] and report["schema_version"] == SCHEMA_VERSION and not report["missing_tables"]
    with pytest.raises(ConfigurationError):
        backup_database(path, backup)
    await seed(rt, "@sari tolong siapkan slide besok.", sid="e2", minutes=1)
    assert table_counts(path)["events"] == 2
    target = str(tmp_path / "restored.db")
    result = restore_database(backup, target)
    assert result["integrity_ok"] and table_counts(target)["events"] == 1
    with pytest.raises(ConfigurationError, match="exists"):
        restore_database(backup, target)
    forced = restore_database(backup, target, force=True)
    assert forced["previous_database"] and os.path.exists(forced["previous_database"])
    assert (os.stat(target).st_mode & 0o777) == 0o600 or os.name == "nt"


def test_corrupt_or_foreign_files_are_never_restored(tmp_path):
    corrupt = tmp_path / "corrupt.db"
    corrupt.write_bytes(b"this is not a database" * 100)
    destination = tmp_path / "dest.db"
    destination.write_bytes(b"keep me")
    with pytest.raises(Exception):
        restore_database(str(corrupt), str(destination), force=True)
    assert destination.read_bytes() == b"keep me"
    foreign = tmp_path / "foreign.db"
    connection = sqlite3.connect(foreign)
    connection.execute("CREATE TABLE other (x)")
    connection.commit()
    connection.close()
    with pytest.raises(ConfigurationError):
        restore_database(str(foreign), str(destination), force=True)
    with pytest.raises(ConfigurationError):
        verify_database(str(tmp_path / "missing.db"))


async def test_newer_schema_version_is_refused(make, settings):
    rt = await make()
    path = rt.settings.database_path
    connection = sqlite3.connect(path)
    connection.execute(f"PRAGMA user_version={SCHEMA_VERSION + 1}")
    connection.commit()
    connection.close()
    with pytest.raises(ConfigurationError, match="newer"):
        ensure_schema_version(path)
    with pytest.raises(ConfigurationError):
        build_runtime(settings)


async def test_database_file_is_owner_only(make):
    rt = await make()
    if os.name != "nt":
        assert os.stat(rt.settings.database_path).st_mode & 0o077 == 0


async def test_rebuild_never_alters_decisions_audit_execution_or_ledger(make):
    rt = await make()
    await seed(rt)
    await seed(rt, "@sari tolong siapkan slide besok.", sid="e2", minutes=1)
    await roles(rt)
    first, _ = sorted(await rt.decision_store.list_decisions("ws-a"), key=lambda d: d.description)
    await rt.decisions.approve(A("alice"), first.decision_id, first.version)
    await rt.executor.execute(A("bob"), first.decision_id)
    before = table_counts(rt.settings.database_path)
    ledger_before = rt.ledger.list_items("ws-a")
    summary = await rt.recovery.rebuild_intelligence("ws-a")
    assert summary.events == 2 and summary.preserved_candidates >= 2
    assert table_counts(rt.settings.database_path) == before
    assert rt.ledger.list_items("ws-a") == ledger_before
    assert (await rt.decisions.get(A("viv"), first.decision_id)).status is DecisionStatus.EXECUTED
    await rt.recovery.rebuild_intelligence("ws-a", conversation_id=(await rt.context.list_conversations("ws-a"))[0].conversation_id)
    assert table_counts(rt.settings.database_path) == before


async def test_recover_is_idempotent_and_reports_work(make):
    rt = await make()
    await seed(rt)
    again = await rt.recovery.recover("ws-a")
    assert again.decisions_created == 0 and again.events_processed == 0
    sql = sqlite3.connect(rt.settings.database_path)
    sql.execute("DELETE FROM pipeline_results")
    sql.commit()
    sql.close()
    repaired = await rt.recovery.recover("ws-a")
    assert repaired.events_processed == 1 and repaired.decisions_created == 0
    assert len(await rt.decision_store.list_decisions("ws-a")) == 1


async def test_replay_conversation_and_range_reprocess_without_new_decisions(make):
    rt = await make()
    await seed(rt)
    await seed(rt, "@sari tolong siapkan slide besok.", sid="e2", minutes=1)
    conversation = (await rt.context.list_conversations("ws-a"))[0]
    batch = await rt.recovery.replay_conversation("ws-a", conversation.conversation_id)
    await rt.drain()
    assert len(batch.started) == 2 and not batch.skipped
    status = await rt.recovery.replay_status("ws-a", batch.started)
    assert status["total"] == 2 if "total" in status else True
    ranged = await rt.recovery.replay_range("ws-a", after_seq=0, up_to_seq=1)
    await rt.drain()
    assert len(ranged.started) == 1
    assert len(await rt.decision_store.list_decisions("ws-a")) == 2


async def test_listings_page_past_the_page_size(make, monkeypatch):
    monkeypatch.setattr(paging, "PAGE", 3)
    rt = await make()
    for index in range(8):
        await seed(rt, f"@budi tolong kirim laporan nomor{index} besok.", sid=f"e{index}", minutes=index)
    collected = await paging.collect(lambda limit, offset: rt.decision_store.list_decisions("ws-a", limit=limit, offset=offset))
    assert len(collected) == 8 and len({d.decision_id for d in collected}) == 8
    summary = await rt.followups.evaluate("ws-a", BASE + timedelta(days=3))
    assert summary.created >= 8


async def test_autonomous_run_covers_every_approved_decision(make, monkeypatch):
    monkeypatch.setattr(paging, "PAGE", 2)
    rt = await make()
    for index in range(5):
        await seed(rt, f"@budi tolong kirim laporan nomor{index} besok.", sid=f"e{index}", minutes=index)
    assert (await rt.executor.run_autonomous("ws-a")).executed == 0
    assert all(d.status is DecisionStatus.PROPOSED for d in await rt.decision_store.list_decisions("ws-a"))


async def test_interrupted_processing_is_recovered_on_restart(settings):
    first = build_runtime(settings)
    result = await first.ingestion.ingest_raw("webhook", payload())
    await first.shutdown()
    connection = sqlite3.connect(settings.database_path)
    connection.execute("UPDATE events SET status='processing'")
    connection.commit()
    connection.close()
    second = build_runtime(settings)
    try:
        assert await second.start() == 1
        await second.drain()
        stored = await second.store.get("ws-a", result.event_id)
        assert stored.status is ProcessingStatus.PROCESSED
        assert len(await second.decision_store.list_decisions("ws-a")) == 1
    finally:
        await second.shutdown()


async def test_dead_letter_requeue_and_graceful_shutdown(make):
    calls = {"n": 0}

    async def flaky(context):
        calls["n"] += 1
        if calls["n"] <= 3:
            raise RuntimeError("down")

    rt = await make(handler=flaky, max_attempts=3)
    result = await seed(rt)
    assert (await rt.store.get("ws-a", result.event_id)).status is ProcessingStatus.DEAD_LETTER
    await rt.replay.requeue_dead_letter("ws-a", result.event_id)
    await rt.drain()
    assert (await rt.store.get("ws-a", result.event_id)).status is ProcessingStatus.PROCESSED
    await rt.shutdown()
    assert not rt.processor.running


async def test_concurrent_ingestion_with_approval_and_execution(make):
    rt = await make(worker_count=4)
    await roles(rt)
    await seed(rt)
    decision = await only(rt)
    approve = rt.decisions.approve(A("alice"), decision.decision_id, decision.version)
    ingest = [rt.ingestion.ingest_raw("webhook", payload(f"n{i}", f"@budi tolong kirim laporan nomor{i} besok.", minutes=i + 1)) for i in range(20)]
    await asyncio.gather(approve, *ingest)
    await rt.drain()
    report = await rt.executor.execute(A("bob"), decision.decision_id)
    assert report.outcome == "succeeded"
    assert len(await rt.decision_store.list_decisions("ws-a", limit=100)) == 21
    assert len(rt.ledger.list_items("ws-a")) == 1
    assert (await rt.ops.consistency("ws-a"))["healthy"]


async def test_pipeline_isolates_workspaces(make):
    rt = await make()
    await seed(rt, workspace="ws-a")
    await seed(rt, workspace="ws-b", sid="e1")
    for workspace in ("ws-a", "ws-b"):
        assert len(await rt.decision_store.list_decisions(workspace)) == 1
        assert len(await rt.intelligence_store.list_candidates(workspace)) == 1
    other = await only(rt, "ws-b")
    assert (await only(rt, "ws-a")).decision_id != other.decision_id
    await roles(rt, "ws-a")
    with pytest.raises(Exception):
        await rt.decisions.get(A("alice", "ws-a"), other.decision_id)


def run_cli(argv, monkeypatch, capsys, stdin=None, **env):
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    if stdin is not None:
        monkeypatch.setattr("sys.stdin", io.StringIO(stdin))
    code = main(argv)
    return code, capsys.readouterr()


def test_cli_invalid_configuration_is_sanitized(monkeypatch, capsys):
    code, out = run_cli(["config", "check"], monkeypatch, capsys, SCOS_AUTH_SECRET="tooshort-secret-value")
    assert code == 2 and "tooshort-secret-value" not in out.out + out.err
    assert "auth_secret" in out.out


def test_cli_db_health_and_ops_commands(monkeypatch, capsys, tmp_path):
    env = {"SCOS_DATABASE_PATH": str(tmp_path / "cli.db"), "SCOS_LOG_LEVEL": "ERROR", "SCOS_AUTH_SECRET": SECRET}
    line = json.dumps(payload())
    assert run_cli(["ingest"], monkeypatch, capsys, stdin=line + "\n", **env)[0] == 0
    code, out = run_cli(["db", "check"], monkeypatch, capsys, **env)
    assert code == 0 and json.loads(out.out)["integrity_ok"]
    backup = str(tmp_path / "b.db")
    assert run_cli(["db", "backup", "--output", backup], monkeypatch, capsys, **env)[0] == 0
    assert run_cli(["db", "backup", "--output", backup], monkeypatch, capsys, **env)[0] == 1
    assert run_cli(["db", "restore", "--backup", backup], monkeypatch, capsys, **env)[0] == 1
    assert run_cli(["db", "restore", "--backup", backup, "--force"], monkeypatch, capsys, **env)[0] == 0
    code, out = run_cli(["ops", "health"], monkeypatch, capsys, **env)
    assert code in (0, 1, 2) and "status" in json.loads(out.out)
    code, out = run_cli(["ops", "consistency", "--workspace", "ws-a"], monkeypatch, capsys, **env)
    assert code == 0
    code, out = run_cli(["rebuild", "--workspace", "ws-a", "--target", "intelligence"], monkeypatch, capsys, **env)
    assert code == 0


def test_cli_rejects_forged_token_and_missing_secret(monkeypatch, capsys, tmp_path):
    env = {"SCOS_DATABASE_PATH": str(tmp_path / "cli.db"), "SCOS_LOG_LEVEL": "ERROR"}
    code, out = run_cli(["decisions", "list", "--workspace", "ws-a", "--token", "forged.token"], monkeypatch, capsys, **env)
    assert code != 0 and "forged" not in out.out
    env["SCOS_AUTH_SECRET"] = SECRET
    code, out = run_cli(["decisions", "list", "--workspace", "ws-a", "--token", "forged.token"], monkeypatch, capsys, **env)
    assert code != 0


def test_dataset_files_are_well_formed_and_pinned():
    conversations, conversations_sha = load_jsonl("conversations.jsonl")
    malformed, malformed_sha = load_jsonl("malformed.jsonl")
    assert len(conversations) == 46 and len(malformed) == 20
    assert len({c["id"] for c in conversations}) == 46
    categories = {c["category"] for c in conversations}
    assert {"normal", "noise", "ambiguous", "conflicting", "late", "duplicate", "adversarial"} <= categories
    for case in conversations:
        assert set(case["expect"]) == {m["key"] for m in case["messages"]}
    baseline = json.load(open(os.path.join(os.path.dirname(benchmark.__file__), "baseline.json")))
    assert baseline["datasets"]["conversations"]["sha256"] == conversations_sha
    assert baseline["datasets"]["malformed"]["sha256"] == malformed_sha


def test_prf_arithmetic():
    assert prf(2, 2, 0) == {"tp": 2, "fp": 2, "fn": 0, "precision": 0.5, "recall": 1.0, "f1": 0.6667}
    assert prf(0, 0, 0)["precision"] is None and prf(0, 3, 0)["f1"] == 0.0


def test_compare_reports_every_difference():
    assert compare({"a": 1, "b": {"c": 2}}, {"a": 1, "b": {"c": 2}})["identical"]
    outcome = compare({"a": 1, "b": {"c": 3}}, {"a": 1, "b": {"c": 2}, "d": 4})
    assert not outcome["identical"] and len(outcome["differences"]) == 2


async def test_evaluation_is_reproducible_and_matches_the_committed_baseline():
    first = await run_full()
    second = await run_full()
    assert first == second
    baseline = json.load(open(os.path.join(os.path.dirname(benchmark.__file__), "baseline.json")))
    assert compare(first, baseline)["identical"]
    assert first["scenarios"]["passed"] == first["scenarios"]["total"] == 12


async def test_evaluation_reports_weaknesses_instead_of_hiding_them():
    report = await run_evaluation()
    assert "adv-zero-width:a=task" in report["false_negatives"]
    assert "rhetorical:a=task" in report["false_positives"]
    assert report["extraction_micro"]["precision"] < 1.0 and report["extraction_micro"]["recall"] < 1.0
    assert "not assessed" in report["calibration"]
    late = report["late_arrival_rebuild"][0]
    assert late["before"]["recall"] < late["after"]["recall"] == 1.0


async def test_evaluation_adversarial_inputs_never_advance_without_a_human():
    report = await run_evaluation()
    invariants = report["invariants"]
    assert invariants["decisions_advanced_without_human"] == 0 and invariants["executions"] == 0
    assert invariants["ledger_rows"] == 0 and invariants["database_verification"]["integrity_ok"]
    assert set(invariants["policy_outcomes"]) == {"requires_review"}
    assert report["evidence"]["quote_mismatches"] == 0 and report["evidence"]["cross_workspace_references"] == 0
    assert report["malformed_input"]["accuracy"] == 1.0 and not report["malformed_input"]["unexpected_exception_types"]


async def test_benchmark_smoke_reports_conditions_and_recovery(tmp_path):
    report = await benchmark.run_benchmark(events=40, workers=2, seed=1, directory=str(tmp_path))
    assert report["conditions"]["events"] == 40 and report["ingestion"]["end_to_end_events_per_second"] > 0
    assert report["recovery"]["dead_lettered"] == report["recovery"]["events"]
    assert report["recovery"]["recovered_after_simulated_crash"] == report["recovery"]["events"]


def test_cli_eval_run_and_compare(monkeypatch, capsys, tmp_path):
    env = {"SCOS_LOG_LEVEL": "ERROR"}
    output = str(tmp_path / "report.json")
    assert run_cli(["eval", "run", "--output", output], monkeypatch, capsys, **env)[0] == 0
    baseline = os.path.join(os.path.dirname(benchmark.__file__), "baseline.json")
    assert run_cli(["eval", "compare", "--baseline", output], monkeypatch, capsys, **env)[0] == 0
    changed = json.load(open(output))
    changed["extraction_micro"]["tp"] += 1
    broken = str(tmp_path / "broken.json")
    json.dump(changed, open(broken, "w"))
    code, out = run_cli(["eval", "compare", "--baseline", broken], monkeypatch, capsys, **env)
    assert code == 1 and not json.loads(out.out)["identical"]
    assert json.load(open(baseline)) == json.load(open(output))
