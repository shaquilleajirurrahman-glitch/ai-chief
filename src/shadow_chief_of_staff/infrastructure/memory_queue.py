from __future__ import annotations

import asyncio

from shadow_chief_of_staff.core.events import QueueMessage


class InMemoryEventQueue:
    def __init__(self, maxsize: int = 0) -> None:
        self._queue: asyncio.Queue[QueueMessage] = asyncio.Queue(maxsize=maxsize)

    async def put(self, message: QueueMessage) -> None:
        await self._queue.put(message)

    async def get(self) -> QueueMessage:
        return await self._queue.get()

    def task_done(self) -> None:
        self._queue.task_done()

    def qsize(self) -> int:
        return self._queue.qsize()

    async def join(self) -> None:
        await self._queue.join()
