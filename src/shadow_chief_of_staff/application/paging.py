from __future__ import annotations

from typing import Any, Awaitable, Callable

PAGE = 500


async def collect(fetch: Callable[[int, int], Awaitable[list[Any]]]) -> list[Any]:
    items: list[Any] = []
    offset = 0
    while True:
        batch = await fetch(PAGE, offset)
        items.extend(batch)
        if len(batch) < PAGE:
            return items
        offset += PAGE
