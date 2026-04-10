from __future__ import annotations

import asyncio
import os
import platform
import random
import sqlite3
import statistics
import tempfile
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from shadow_chief_of_staff.application.runtime import build_runtime
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.decisions import Actor

BASE = datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc)
TEMPLATES = (
    "@{name} tolong kirim laporan {topic} besok.",
    "Saya akan menyelesaikan {topic} hari ini.",
    "Ada risiko delay pada {topic} minggu ini.",
    "Kita putuskan memakai vendor {name} untuk {topic}.",
    "Apakah {topic} sudah siap untuk review tim?",
    "oke",
    "selamat pagi semuanya",
    "terima kasih {name}",
    "Progres {topic} berjalan sesuai rencana kemarin.",
)
NAMES = ("budi", "sari", "andi", "dewi", "rina")
TOPICS = ("laporan", "anggaran", "kontrak", "migrasi", "desain", "audit", "rilis")


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def summarize(values: list[float]) -> dict[str, float]:
    return {
        "p50_ms": round(statistics.median(values) * 1000, 3),
        "p95_ms": round(percentile(values, 0.95) * 1000, 3),
        "max_ms": round(max(values) * 1000, 3),
    }


def payloads(count: int, workspace: str, seed: int, conversations: int) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    out = []
    for index in range(count):
        template = rng.choice(TEMPLATES)
        content = template.format(name=rng.choice(NAMES), topic=f"{rng.choice(TOPICS)}-{index}")
        out.append({
            "workspace_id": workspace,
            "source_event_id": f"b{index}",
            "channel_id": "bench",
            "thread_id": f"t{index % conversations}",
            "sender": {"id": f"u{index % 7}"},
            "occurred_at": (BASE + timedelta(seconds=index)).isoformat(),
            "content": content,
        })
    return out


async def timed(operation) -> tuple[Any, float]:
    started = time.perf_counter()
    result = await operation()
    return result, time.perf_counter() - started


async def run_benchmark(events: int = 500, workers: int = 2, seed: int = 7, directory: str | None = None) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(dir=directory) as scratch:
        settings = Settings(
            database_path=os.path.join(scratch, "bench.db"), worker_count=workers, queue_maxsize=max(events, 1000),
            retry_base_delay_seconds=0, shutdown_timeout_seconds=30,
        )
        report: dict[str, Any] = {
            "conditions": {
                "events": events, "workers": workers, "seed": seed, "python": platform.python_version(),
                "platform": platform.platform(), "cpus": os.cpu_count(), "sqlite": sqlite3.sqlite_version,
                "storage": "tmp directory of the executing environment",
            }
        }
        runtime = build_runtime(settings)
        await runtime.start()
        try:
            ingest_latencies: list[float] = []
            started = time.perf_counter()
            for raw in payloads(events, "bench", seed, max(1, events // 10)):
                _, elapsed = await timed(lambda raw=raw: runtime.ingestion.ingest_raw("webhook", raw))
                ingest_latencies.append(elapsed)
            ingest_seconds = time.perf_counter() - started
            await runtime.drain()
            total_seconds = time.perf_counter() - started
            report["ingestion"] = {
                "enqueue_events_per_second": round(events / ingest_seconds, 1),
                "end_to_end_events_per_second": round(events / total_seconds, 1),
                "ingest_latency": summarize(ingest_latencies),
                "drain_seconds_after_last_ingest": round(total_seconds - ingest_seconds, 3),
            }
            candidates = await runtime.intelligence_store.list_candidates("bench", limit=1000)
            decisions = await runtime.decision_store.list_decisions("bench", limit=1000)
            report["volumes"] = {"candidates_first_page": len(candidates), "decisions_first_page": len(decisions)}
            reads: dict[str, Any] = {}
            _, reads["list_decisions_1000_seconds"] = await timed(lambda: runtime.decision_store.list_decisions("bench", limit=1000))
            _, reads["list_candidates_1000_seconds"] = await timed(lambda: runtime.intelligence_store.list_candidates("bench", limit=1000))
            _, reads["register_candidates_noop_seconds"] = await timed(lambda: runtime.decisions.register_candidates("bench"))
            _, reads["followup_evaluate_seconds"] = await timed(lambda: runtime.followups.evaluate("bench", BASE + timedelta(days=3)))
            around: list[float] = []
            for stored in (await runtime.store.list_events("bench", limit=50)):
                _, elapsed = await timed(lambda stored=stored: runtime.context.around("bench", stored.event.event_id, before=20, after=5))
                around.append(elapsed)
            reads["context_around"] = summarize(around)
            report["reads"] = {k: (round(v, 4) if isinstance(v, float) else v) for k, v in reads.items()}
        finally:
            await runtime.shutdown()
        report["recovery"] = await recovery_benchmark(scratch, min(events, 200))
    return report


async def recovery_benchmark(scratch: str, count: int) -> dict[str, Any]:
    settings = Settings(
        database_path=os.path.join(scratch, "recovery.db"), worker_count=2, max_attempts=3, retry_base_delay_seconds=0,
        shutdown_timeout_seconds=30,
    )
    failures = {"calls": 0}

    async def always_fail(context) -> None:
        failures["calls"] += 1
        raise RuntimeError("benchmark failure")

    runtime = build_runtime(settings, always_fail)
    await runtime.start()
    started = time.perf_counter()
    for raw in payloads(count, "recovery", 3, 5):
        await runtime.ingestion.ingest_raw("webhook", raw)
    await runtime.drain()
    dlq_seconds = time.perf_counter() - started
    dead = await runtime.store.list_events("recovery", status=__import__("shadow_chief_of_staff.core.events", fromlist=["ProcessingStatus"]).ProcessingStatus.DEAD_LETTER, limit=1000)
    await runtime.shutdown()

    connection = sqlite3.connect(settings.database_path)
    connection.execute("UPDATE events SET status='processing' WHERE status='dead_letter'")
    connection.commit()
    connection.close()
    runtime = build_runtime(settings)
    started = time.perf_counter()
    recovered = await runtime.start()
    await runtime.drain()
    recovery_seconds = time.perf_counter() - started
    await runtime.shutdown()
    return {
        "events": count,
        "handler_calls_until_dead_letter": failures["calls"],
        "dead_lettered": len(dead),
        "seconds_to_exhaust_retries_and_dead_letter_all": round(dlq_seconds, 3),
        "recovered_after_simulated_crash": recovered,
        "seconds_to_recover_and_reprocess": round(recovery_seconds, 3),
    }
