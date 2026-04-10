from __future__ import annotations

import threading
from typing import Any


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], int] = {}
        self._timings: dict[str, list[float]] = {}

    def incr(self, name: str, amount: int = 1, **labels: Any) -> None:
        key = (name, tuple(sorted((k, str(v)) for k, v in labels.items())))
        with self._lock:
            self._counters[key] = self._counters.get(key, 0) + amount

    def observe(self, name: str, seconds: float) -> None:
        with self._lock:
            entry = self._timings.setdefault(name, [0, 0.0, 0.0])
            entry[0] += 1
            entry[1] += seconds
            entry[2] = max(entry[2], seconds)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            counters: dict[str, Any] = {}
            for (name, labels), value in sorted(self._counters.items()):
                suffix = ",".join(f"{k}={v}" for k, v in labels)
                counters[f"{name}{{{suffix}}}" if suffix else name] = value
            timings = {
                name: {"count": int(c), "mean_ms": round(total / c * 1000, 3), "max_ms": round(peak * 1000, 3)}
                for name, (c, total, peak) in sorted(self._timings.items())
            }
        return {"counters": counters, "timings": timings}
