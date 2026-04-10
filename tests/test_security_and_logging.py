import io
import json
import logging

import pytest

from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.core.errors import InvalidPayload, InvalidSignature
from shadow_chief_of_staff.infrastructure.logging import configure_logging
from shadow_chief_of_staff.integrations.webhook import sign_body

from conftest import Recorder, raw_payload


def signed_runtime(settings):
    return build_runtime(settings.model_copy(update={"webhook_secret": "s3cret"}), Recorder())


async def test_valid_signature_is_ingested(settings):
    runtime = signed_runtime(settings)
    body = json.dumps(raw_payload()).encode()
    result = await runtime.ingestion.ingest_signed("webhook", body, sign_body("s3cret", body))
    assert result.created
    await runtime.shutdown()


@pytest.mark.parametrize("signature", [None, "", "sha256=deadbeef", "wrong"])
async def test_bad_signature_is_rejected_and_nothing_persists(settings, signature):
    runtime = signed_runtime(settings)
    body = json.dumps(raw_payload()).encode()
    with pytest.raises(InvalidSignature):
        await runtime.ingestion.ingest_signed("webhook", body, signature)
    assert await runtime.store.list_events("ws-a") == []
    await runtime.shutdown()


async def test_tampered_body_is_rejected(settings):
    runtime = signed_runtime(settings)
    body = json.dumps(raw_payload()).encode()
    signature = sign_body("s3cret", body)
    with pytest.raises(InvalidSignature):
        await runtime.ingestion.ingest_signed("webhook", body.replace(b"laporan", b"hacked"), signature)
    await runtime.shutdown()


async def test_signed_ingest_refused_when_no_secret_configured(settings):
    runtime = build_runtime(settings, Recorder())
    body = json.dumps(raw_payload()).encode()
    with pytest.raises(InvalidSignature):
        await runtime.ingestion.ingest_signed("webhook", body, sign_body("", body))
    await runtime.shutdown()


async def test_signed_non_object_body_rejected(settings):
    runtime = signed_runtime(settings)
    body = b"[1,2]"
    with pytest.raises(InvalidPayload):
        await runtime.ingestion.ingest_signed("webhook", body, sign_body("s3cret", body))
    await runtime.shutdown()


def test_secret_is_not_exposed_in_settings_repr(settings):
    assert "s3cret" not in repr(settings.model_copy(update={"webhook_secret": "s3cret"}))


async def test_processing_logs_are_structured_with_correlation_id(runtime):
    stream = io.StringIO()
    configure_logging("INFO", stream)
    try:
        result = await runtime.ingestion.ingest_raw("webhook", raw_payload())
        await runtime.drain()
    finally:
        logging.getLogger().handlers.clear()
    entries = [json.loads(line) for line in stream.getvalue().splitlines()]
    processed = [e for e in entries if e["message"] == "event processed"]
    assert len(processed) == 1
    assert processed[0]["event_id"] == str(result.event_id)
    assert processed[0]["workspace_id"] == "ws-a"
    assert processed[0]["correlation_id"] == str(result.event_id)
    assert "kirim laporan" not in stream.getvalue()


async def test_failure_logs_include_attempt_and_outcome(runtime, recorder):
    stream = io.StringIO()
    configure_logging("INFO", stream)
    recorder.always_fail.add("evt-1")
    try:
        await runtime.ingestion.ingest_raw("webhook", raw_payload())
        await runtime.drain()
    finally:
        logging.getLogger().handlers.clear()
    failures = [json.loads(l) for l in stream.getvalue().splitlines() if '"handler failed"' in l]
    assert [f["outcome"] for f in failures] == ["retry", "retry", "dead_letter"]
    assert [f["attempt"] for f in failures] == [1, 2, 3]
