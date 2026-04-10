from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Callable

from shadow_chief_of_staff.application.actions import ActionRegistry
from shadow_chief_of_staff.application.revalidation import Revalidator
from shadow_chief_of_staff.core.decisions import (
    SYSTEM_PREFIX,
    ActionRequest,
    Actor,
    Decision,
    DecisionStatus,
    Execution,
    ExecutionAttempt,
    ExecutionStatus,
    Permission,
    PolicyOutcome,
)
from shadow_chief_of_staff.core.errors import (
    AuthorizationDenied,
    DecisionNotFound,
    InvalidTransition,
    RevalidationFailed,
    ScosError,
)
from shadow_chief_of_staff.application.paging import collect
from shadow_chief_of_staff.infrastructure.metrics import Metrics
from shadow_chief_of_staff.infrastructure.sqlite_decision_store import SqliteDecisionStore, execution_key_for

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExecutionReport:
    decision: Decision
    execution: Execution | None
    outcome: str
    detail: str = ""


@dataclass(frozen=True)
class AutonomySummary:
    executed: int = 0
    failed: int = 0
    expired: int = 0


class ExecutionService:
    def __init__(
        self,
        store: SqliteDecisionStore,
        revalidator: Revalidator,
        actions: ActionRegistry,
        clock: Callable[[], datetime],
        timeout_seconds: float,
        lease_seconds: float,
        metrics: Metrics | None = None,
    ) -> None:
        self._metrics = metrics or Metrics()
        self._store = store
        self._revalidator = revalidator
        self._actions = actions
        self._clock = clock
        self._timeout = timeout_seconds
        self._lease = lease_seconds

    async def _fail_revalidation(self, decision: Decision, problems: list[str]) -> RevalidationFailed:
        await self._store.transition(
            decision.workspace_id, decision.decision_id, DecisionStatus.FAILED,
            Actor.system(decision.workspace_id, "revalidation"), "revalidation failed: " + ", ".join(problems)[:300],
            None, None, self._clock(),
        )
        self._metrics.incr("execution_revalidation_failed")
        logger.warning(
            "execution revalidation failed",
            extra={"workspace_id": decision.workspace_id, "decision_id": decision.decision_id, "problems": ", ".join(problems)[:300]},
        )
        return RevalidationFailed(", ".join(problems))

    async def execute(self, actor: Actor, decision_id: str) -> ExecutionReport:
        if not actor.is_valid:
            raise AuthorizationDenied("missing identity or workspace")
        workspace_id = actor.workspace_id
        require = None if actor.is_system else Permission.EXECUTE
        if require is not None:
            await self._store.authorize(workspace_id, actor, require, "decision", decision_id, "execution.request", self._clock())
        decision = await self._store.get_decision(workspace_id, decision_id)
        if decision is None:
            raise DecisionNotFound(decision_id)
        if decision.status is DecisionStatus.EXECUTED:
            return ExecutionReport(decision, await self._store.get_execution(workspace_id, decision_id), "already_executed")
        if decision.status is not DecisionStatus.APPROVED:
            raise InvalidTransition(f"decision is {decision.status.value}, not approved")
        now = self._clock()
        if decision.expires_at is not None and decision.expires_at <= now:
            await self._store.expire_due(workspace_id, now)
            raise RevalidationFailed("decision expired")

        approver = decision.approved_by
        auto_approved = approver is None or approver.startswith(SYSTEM_PREFIX)
        if actor.is_system and not auto_approved:
            await self._store.record_audit(
                workspace_id, actor.actor_id, "execution.request", "decision", decision_id, "denied",
                {"reason": "human approved decisions need a human executor"}, now,
            )
            raise AuthorizationDenied("human approved decisions need a human executor")
        check = await self._revalidator.check(decision)
        problems = list(check.problems)
        outcome = check.evaluation.outcome if check.evaluation else None
        if auto_approved and outcome is not PolicyOutcome.AUTO_ELIGIBLE:
            problems.append("policy_no_longer_auto_eligible")
        if not auto_approved and not await self._store.has_permission(workspace_id, approver, Permission.APPROVE):
            problems.append("approver_no_longer_authorized")
        adapter = self._actions.adapter(decision.action_type)
        if adapter is None:
            problems.append("no_adapter_for_action")
        if check.evaluation is not None:
            await self._store.record_evaluation(workspace_id, decision.candidate_id, "execution", check.evaluation, actor.actor_id, now)
        if problems:
            raise await self._fail_revalidation(decision, problems)
        assert adapter is not None

        execution, attempt = await self._store.claim_execution(workspace_id, decision_id, actor, require, self._lease, now)
        if attempt is None:
            current = await self._store.get_decision(workspace_id, decision_id)
            return ExecutionReport(current, execution, "already_executed")
        request = ActionRequest(
            execution_key=execution_key_for(decision_id),
            workspace_id=workspace_id,
            decision_id=decision_id,
            action_type=decision.action_type,
            description=decision.description,
            payload=decision.payload,
            evidence=decision.evidence,
        )
        error: str | None = None
        result: dict | None = None
        started = time.perf_counter()
        try:
            adapter_outcome = await asyncio.wait_for(adapter.execute(request), self._timeout)
        except asyncio.TimeoutError:
            status, error = ExecutionStatus.TIMED_OUT, f"adapter timed out after {self._timeout}s; outcome unknown"
        except Exception as exc:
            status, error = ExecutionStatus.FAILED, f"{type(exc).__name__}: {exc}"[:500]
        else:
            result = adapter_outcome.result
            if adapter_outcome.confirmed:
                status = ExecutionStatus.SUCCEEDED
            else:
                status, error = ExecutionStatus.FAILED, f"adapter did not confirm success: {adapter_outcome.detail}"[:500]
        final = await self._store.finish_execution(workspace_id, decision_id, attempt, actor, status, error, result, self._clock())
        stored = await self._store.get_execution(workspace_id, decision_id)
        self._metrics.incr("executions", outcome=status.value)
        self._metrics.observe("execution_seconds", time.perf_counter() - started)
        logger.info(
            "execution finished",
            extra={"workspace_id": workspace_id, "decision_id": decision_id, "actor_id": actor.actor_id,
                   "outcome": status.value, "attempt": attempt},
        )
        return ExecutionReport(final, stored, status.value, error or "")

    async def run_autonomous(self, workspace_id: str) -> AutonomySummary:
        system = Actor.system(workspace_id, "autonomy")
        expired = len(await self._store.expire_due(workspace_id, self._clock()))
        executed = failed = 0
        approved = await collect(
            lambda limit, offset: self._store.list_decisions(
                workspace_id, status=DecisionStatus.APPROVED, limit=limit, offset=offset
            )
        )
        for decision in approved:
            if decision.approved_by is None or not decision.approved_by.startswith(SYSTEM_PREFIX):
                continue
            try:
                report = await self.execute(system, decision.decision_id)
            except ScosError:
                failed += 1
                continue
            if report.outcome == ExecutionStatus.SUCCEEDED.value:
                executed += 1
            elif report.outcome != "already_executed":
                failed += 1
        return AutonomySummary(executed=executed, failed=failed, expired=expired)

    async def attempts(self, actor: Actor, decision_id: str) -> list[ExecutionAttempt]:
        await self._store.authorize(actor.workspace_id, actor, Permission.VIEW, "decision", decision_id, "execution.view", self._clock())
        return await self._store.list_attempts(actor.workspace_id, decision_id)
