from __future__ import annotations

import asyncio
import logging
import time
from typing import Awaitable, Callable

from shadow_chief_of_staff.config import Settings
from shadow_chief_of_staff.core.events import ProcessingContext, QueueMessage
from shadow_chief_of_staff.core.ports import EventQueue, EventStore, FailureOutcome
from shadow_chief_of_staff.infrastructure.logging import correlation_id
from shadow_chief_of_staff.infrastructure.metrics import Metrics

logger = logging.getLogger(__name__)

EventHandler = Callable[[ProcessingContext], Awaitable[None]]


class EventProcessor:
    def __init__(
        self, store: EventStore, queue: EventQueue, handler: EventHandler, settings: Settings, metrics: Metrics | None = None
    ) -> None:
        self._metrics = metrics or Metrics()
        self._store = store
        self._queue = queue
        self._handler = handler
        self._settings = settings
        self._stopping = asyncio.Event()
        self._workers: list[asyncio.Task[None]] = []
        self._busy: set[asyncio.Task[None]] = set()

    @property
    def running(self) -> bool:
        return any(not worker.done() for worker in self._workers)

    async def start(self) -> int:
        recovered = await self._store.recover_unfinished()
        for message in recovered:
            await self._queue.put(message)
        self._stopping.clear()
        self._workers = [
            asyncio.create_task(self._worker(index), name=f"scos-worker-{index}")
            for index in range(self._settings.worker_count)
        ]
        return len(recovered)

    async def stop(self) -> None:
        self._stopping.set()
        if not self._workers:
            return
        for worker in self._workers:
            if worker not in self._busy:
                worker.cancel()
        _, pending = await asyncio.wait(self._workers, timeout=self._settings.shutdown_timeout_seconds)
        if pending:
            logger.error("workers exceeded the shutdown timeout and were cancelled", extra={"count": len(pending)})
            for worker in pending:
                worker.cancel()
            await asyncio.wait(pending, timeout=self._settings.shutdown_timeout_seconds)
        self._workers = []

    async def _worker(self, index: int) -> None:
        while not self._stopping.is_set():
            message = await self._queue.get()
            current = asyncio.current_task()
            assert current is not None
            self._busy.add(current)
            token = correlation_id.set(str(message.replay_id or message.event_id))
            try:
                await self._process(message)
            finally:
                correlation_id.reset(token)
                self._busy.discard(current)
                self._queue.task_done()

    async def _process(self, message: QueueMessage) -> None:
        while not self._stopping.is_set():
            claim = await self._store.claim(message)
            if claim is None:
                return
            context = ProcessingContext(event=claim.event, attempt=claim.attempt, replay_id=claim.replay_id)
            started = time.perf_counter()
            try:
                await self._handler(context)
            except asyncio.CancelledError:
                await asyncio.shield(self._store.release(message))
                raise
            except Exception as error:
                error_text = f"{type(error).__name__}: {error}"[:300]
                outcome = await self._store.fail(message, error_text, self._settings.max_attempts)
                self._metrics.incr("handler_failures")
                self._metrics.incr("events_dead_lettered" if outcome is FailureOutcome.DEAD_LETTER else "events_retried")
                logger.warning(
                    "handler failed",
                    extra={
                        "event_id": str(message.event_id),
                        "workspace_id": message.workspace_id,
                        "attempt": claim.attempt,
                        "outcome": outcome.value,
                        "error": error_text,
                    },
                )
                if outcome is FailureOutcome.DEAD_LETTER:
                    return
                if await self._backoff(claim.attempt):
                    return
                continue
            await self._store.complete(message)
            self._metrics.incr("events_processed", replay=claim.replay_id is not None)
            self._metrics.observe("event_processing_seconds", time.perf_counter() - started)
            logger.info(
                "event processed",
                extra={
                    "event_id": str(message.event_id),
                    "workspace_id": message.workspace_id,
                    "attempt": claim.attempt,
                    "replay": claim.replay_id is not None,
                },
            )
            return

    async def _backoff(self, attempt: int) -> bool:
        delay = min(
            self._settings.retry_base_delay_seconds * (2 ** (attempt - 1)),
            self._settings.retry_max_delay_seconds,
        )
        if delay <= 0:
            return self._stopping.is_set()
        try:
            await asyncio.wait_for(self._stopping.wait(), timeout=delay)
        except asyncio.TimeoutError:
            return False
        return True
