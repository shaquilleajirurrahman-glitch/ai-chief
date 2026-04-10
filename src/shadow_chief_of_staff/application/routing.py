from __future__ import annotations

from shadow_chief_of_staff.core.intelligence import (
    COMPLEXITY_ORDER,
    Complexity,
    ExtractionProvider,
    RoutingConstraints,
    RoutingDecision,
    TaskType,
)

FALLBACK_PROVIDER = "rule_based"


class NoEligibleProvider(LookupError):
    pass


class ModelRouter:
    def __init__(self, providers: list[ExtractionProvider], constraints: RoutingConstraints | None = None) -> None:
        self._providers = providers
        self._constraints = constraints or RoutingConstraints()

    async def route(self, task_type: TaskType, complexity: Complexity) -> tuple[RoutingDecision, ExtractionProvider]:
        reasons: list[str] = []
        for provider in self._providers:
            rejection = await self._rejection(provider, task_type, complexity)
            if rejection is None:
                fallback_used = provider.name == FALLBACK_PROVIDER
                if fallback_used and len(self._providers) == 1:
                    reasons.append("no model provider configured")
                reasons.append(f"{provider.name}: selected by fixed rule (first eligible in configured order)")
                return self._decision(task_type, complexity, provider, fallback_used, reasons), provider
            reasons.append(f"{provider.name}: {rejection}")
        raise NoEligibleProvider("; ".join(reasons) or "no providers registered")

    async def _rejection(
        self, provider: ExtractionProvider, task_type: TaskType, complexity: Complexity
    ) -> str | None:
        if task_type not in provider.task_types:
            return f"does not support {task_type.value}"
        if self._constraints.allowed_providers and provider.name not in self._constraints.allowed_providers:
            return "not in allowed_providers"
        if self._constraints.require_deterministic and not provider.deterministic:
            return "non-deterministic provider excluded by constraint"
        if COMPLEXITY_ORDER[complexity] > COMPLEXITY_ORDER[provider.max_complexity]:
            return f"max complexity {provider.max_complexity.value} below {complexity.value}"
        if not await provider.available():
            return "unavailable"
        return None

    @staticmethod
    def _decision(
        task_type: TaskType,
        complexity: Complexity,
        provider: ExtractionProvider,
        fallback_used: bool,
        reasons: list[str],
    ) -> RoutingDecision:
        return RoutingDecision(
            task_type=task_type,
            complexity=complexity,
            provider=provider.name,
            deterministic=provider.deterministic,
            fallback_used=fallback_used,
            reasons=tuple(reasons),
        )
