from __future__ import annotations

from shadow_chief_of_staff.core.decisions import ActionAdapter, ActionSpec


class ActionRegistry:
    def __init__(self) -> None:
        self._specs: dict[str, ActionSpec] = {}
        self._adapters: dict[str, ActionAdapter] = {}

    def register(self, spec: ActionSpec, adapter: ActionAdapter) -> None:
        self._specs[spec.action_type] = spec
        self._adapters[spec.action_type] = adapter

    def spec(self, action_type: str) -> ActionSpec | None:
        return self._specs.get(action_type)

    def adapter(self, action_type: str) -> ActionAdapter | None:
        return self._adapters.get(action_type)

    @property
    def allowlist(self) -> frozenset[str]:
        return frozenset(self._specs)
