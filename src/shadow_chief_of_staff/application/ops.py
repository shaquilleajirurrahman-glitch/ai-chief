from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Callable

from shadow_chief_of_staff.application.processor import EventProcessor
from shadow_chief_of_staff.config import Settings, assess
from shadow_chief_of_staff.infrastructure.memory_queue import InMemoryEventQueue
from shadow_chief_of_staff.infrastructure.metrics import Metrics
from shadow_chief_of_staff.infrastructure.sqlite_ops import SqliteOpsReader

BACKLOG_WARNING = timedelta(minutes=5)
QUEUE_SATURATION = 0.9


class OpsService:
    def __init__(
        self,
        reader: SqliteOpsReader,
        queue: InMemoryEventQueue,
        processor: EventProcessor,
        metrics: Metrics,
        settings: Settings,
        clock: Callable[[], datetime],
    ) -> None:
        self._reader = reader
        self._queue = queue
        self._processor = processor
        self._metrics = metrics
        self._settings = settings
        self._clock = clock

    async def status(self, workspace_id: str | None = None) -> dict[str, Any]:
        report = await self._reader.status(workspace_id, self._clock())
        if workspace_id is None:
            report["queue_depth"] = self._queue.qsize()
            report["queue_capacity"] = self._settings.queue_maxsize
            report["workers_running"] = self._processor.running
            report["metrics"] = self._metrics.snapshot()
        return report

    async def consistency(self, workspace_id: str) -> dict[str, Any]:
        report = await self._reader.consistency(workspace_id, self._clock())
        problems = {
            key: value
            for key, value in report.items()
            if key not in ("workspace_id", "events", "max_seq", "context_checkpoint", "dead_letter_events") and value
        }
        report["healthy"] = not problems and report["dead_letter_events"] == 0
        report["problems"] = problems
        return report

    async def health(self) -> dict[str, Any]:
        checks: dict[str, dict[str, Any]] = {}
        try:
            database_ok = await self._reader.ping()
        except Exception as error:
            database_ok = False
            checks["database"] = {"ok": False, "detail": type(error).__name__}
        if database_ok:
            checks["database"] = {"ok": True, "detail": "reachable"}
        checks["workers"] = {"ok": self._processor.running, "detail": f"{self._settings.worker_count} configured"}
        depth, capacity = self._queue.qsize(), self._settings.queue_maxsize
        checks["queue"] = {"ok": depth < capacity * QUEUE_SATURATION, "detail": f"{depth}/{capacity}"}
        if database_ok:
            now = self._clock()
            snapshot = await self._reader.status(None, now)
            dead = snapshot["events"].get("dead_letter", 0)
            checks["dead_letter"] = {"ok": dead == 0, "detail": f"{dead} events"}
            stuck = snapshot["executions_with_expired_lease"]
            checks["stuck_executions"] = {"ok": stuck == 0, "detail": f"{stuck} executions"}
            oldest = snapshot["oldest_unfinished_event_at"]
            age_ok = oldest is None or now - datetime.fromisoformat(oldest) < BACKLOG_WARNING
            checks["backlog_age"] = {"ok": age_ok, "detail": oldest or "none"}
        if not checks["database"]["ok"] or not checks["workers"]["ok"]:
            overall = "failing"
        elif all(item["ok"] for item in checks.values()):
            overall = "ok"
        else:
            overall = "degraded"
        return {"status": overall, "checks": checks, "warnings": assess(self._settings)}
