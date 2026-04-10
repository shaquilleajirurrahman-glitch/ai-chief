from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, AsyncIterator

import pytest

from shadow_chief_of_staff.application.runtime import Runtime, build_runtime
from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.events import ProcessingContext


def raw_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "workspace_id": "ws-a",
        "source_event_id": "evt-1",
        "channel_id": "general",
        "sender": {"id": "u1", "display_name": "Ani"},
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "content": "kirim laporan jumat",
    }
    payload.update(overrides)
    return payload


class Recorder:
    def __init__(self) -> None:
        self.contexts: list[ProcessingContext] = []
        self.failures_remaining: dict[str, int] = {}
        self.always_fail: set[str] = set()
        self.gate: asyncio.Event | None = None
        self.started = asyncio.Event()

    async def __call__(self, context: ProcessingContext) -> None:
        self.started.set()
        if self.gate is not None:
            await self.gate.wait()
        key = context.event.source_event_id
        if key in self.always_fail:
            raise RuntimeError("permanent failure")
        if self.failures_remaining.get(key, 0) > 0:
            self.failures_remaining[key] -= 1
            raise RuntimeError("transient failure")
        self.contexts.append(context)


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(
        database_path=str(tmp_path / "scos.db"),
        worker_count=2,
        max_attempts=3,
        retry_base_delay_seconds=0,
        shutdown_timeout_seconds=2,
    )


@pytest.fixture
def recorder() -> Recorder:
    return Recorder()


@pytest.fixture
async def runtime(settings: Settings, recorder: Recorder) -> AsyncIterator[Runtime]:
    instance = build_runtime(settings, recorder)
    await instance.start()
    yield instance
    await instance.shutdown()
